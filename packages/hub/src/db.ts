// SQLite 打开 + 内联 SQL 迁移（momo-studio 纪律：迁移是 TS 常量不是 .sql 文件，
// 保证 tsc 产物自包含）。
import { mkdirSync } from 'node:fs';
import path from 'node:path';
import Database from 'better-sqlite3';

/** 迁移序列：下标 +1 = schema_version。已应用迁移不可变，只追加。 */
const MIGRATIONS: readonly string[] = [
  // v1
  `CREATE TABLE IF NOT EXISTS hub_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS nodes (
     id TEXT PRIMARY KEY,
     name TEXT NOT NULL UNIQUE,
     token_hash TEXT NOT NULL UNIQUE,
     enrolled_at INTEGER NOT NULL,
     last_seen_at INTEGER NOT NULL
   )`,
  // v2（M1 资源分发，spec 2026-10-24 §4 SQL 逐字）
  `CREATE TABLE IF NOT EXISTS resources (
     slug TEXT PRIMARY KEY,
     type TEXT NOT NULL,            -- 'agent'|'mcp'|'skill'|'plugin'
     name TEXT NOT NULL,
     author TEXT NOT NULL,
     description TEXT NOT NULL DEFAULT '',
     readme TEXT NOT NULL DEFAULT '',
     tags_json TEXT NOT NULL DEFAULT '[]',
     category TEXT NOT NULL DEFAULT '',
     icon_emoji TEXT NOT NULL DEFAULT '',
     latest_version TEXT NOT NULL
   )`,
  `CREATE TABLE IF NOT EXISTS resource_versions (
     slug TEXT NOT NULL,
     version TEXT NOT NULL,
     checksum TEXT NOT NULL,        -- sha256 hex（服务端自算，C6）
     size_bytes INTEGER NOT NULL,
     published_by TEXT NOT NULL,    -- 节点名
     published_at INTEGER NOT NULL,
     PRIMARY KEY (slug, version)
   )`,
  // v3（M2 工作组三表，spec 2026-10-24 §4 SQL 逐字；快照/委派表随 M2c/d 追加）
  `CREATE TABLE IF NOT EXISTS groups (
     id TEXT PRIMARY KEY, name TEXT NOT NULL, leader_node_id TEXT NOT NULL, created_at INTEGER NOT NULL
   );
   CREATE TABLE IF NOT EXISTS group_members (
     group_id TEXT NOT NULL, node_id TEXT NOT NULL, joined_at INTEGER NOT NULL,
     PRIMARY KEY (group_id, node_id)
   );
   CREATE TABLE IF NOT EXISTS group_invites (
     code TEXT PRIMARY KEY, group_id TEXT NOT NULL, created_at INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0
   )`,
  // v4（M2c 快照表——spec §4 SQL 逐字 + UNIQUE(workspace_name, version)：
  // 同 workspaceName+version 不可变（C4 同款双层 409 的库层兜底）。
  // 迁移不可变纪律：不改写已应用的 v3 串，只追加新条目（delegations 随 M2d 再追加）。
  `CREATE TABLE IF NOT EXISTS workspace_snapshots_meta (
     snapshot_id TEXT PRIMARY KEY, workspace_name TEXT NOT NULL, version TEXT NOT NULL,
     by_node TEXT NOT NULL, checksum TEXT NOT NULL, size_bytes INTEGER NOT NULL, created_at INTEGER NOT NULL,
     UNIQUE (workspace_name, version)
   )`,
  // v5（M2d 委派账本——spec §4 SQL 逐字）。status 七态（M3.1 增 waiting，见 v6）；
  // 迁移合法性由 hub canTransition 单点校验（Review Focus #3），库层只存终值不设约束。
  `CREATE TABLE IF NOT EXISTS delegations (
     task_id TEXT PRIMARY KEY, group_id TEXT NOT NULL, workspace_name TEXT NOT NULL,
     target_node_id TEXT NOT NULL, by_node_id TEXT NOT NULL, title TEXT NOT NULL,
     status TEXT NOT NULL,            -- pending|running|waiting(M3.1)|done|failed|interrupted|cancelled
     session_id TEXT,                 -- 目标节点回填
     created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
   )`,
  // v6（M3.1 HITL L2 远程代答——决策四列，追加纪律）：waiting 态复用既有 status TEXT 列
  // 不加列；决策列全 NULL 缺省（未代答），最新一次代答覆盖（worker 自报 stale 同样记）。
  // 四列各自 ALTER（单条迁移一个 schema_version，v3 多语句同款）。
  `ALTER TABLE delegations ADD COLUMN answered_by TEXT;
   ALTER TABLE delegations ADD COLUMN answer_decision TEXT;
   ALTER TABLE delegations ADD COLUMN answer_message TEXT;
   ALTER TABLE delegations ADD COLUMN answered_at INTEGER`,
  // v7（M3.4 资源生命周期，spec §2.2.1）：resources 墓碑列（撤回 = 目录不可见，
  // 版本行/blob 不删——历史版本下载保留）+ 目录修订号初值（publish/unpublish 同事务
  // 单调 +1）。hub_meta 表 v1 已存在——此处只 INSERT catalog_revision 键，勿重建表。
  `ALTER TABLE resources ADD COLUMN unpublished_at INTEGER;
   INSERT INTO hub_meta (key, value) VALUES ('catalog_revision', '1') ON CONFLICT(key) DO NOTHING`,
  // v8（M5.0 资源归属权威，spec §2）：resources 归属列——NULL = 无主（开放认领；
  // 存量行迁移保持 NULL，现网数据为测试性无损）。悬空（指向已删 nodes 行——仅手工
  // DB 可造成）等同开放认领。语义外键指向 nodes.id，不加 FK 约束（nodes 无删除面，
  // 约束冗余）。
  `ALTER TABLE resources ADD COLUMN owner_node_id TEXT`,
  // v9（1.10.0 工作组平行模式，spec 2026-11-05 §4.1）：groups 模式列（存量组全落
  // 'leader-follower' 缺省——零行为漂移）+ 绑定登记表（PK (group_id, node_id)——
  // 一节点一组一绑定空间；accepts_mirror 镜像接受开关与绑定同表：入组两决定一次
  // 落账）。不加 FK 约束（groups/group_members 均无删除面；leave 清理由应用层）。
  `ALTER TABLE groups ADD COLUMN mode TEXT NOT NULL DEFAULT 'leader-follower';
   CREATE TABLE IF NOT EXISTS group_bindings (
     group_id TEXT NOT NULL,
     node_id TEXT NOT NULL,
     workspace_name TEXT NOT NULL,
     accepts_mirror INTEGER NOT NULL DEFAULT 0,
     updated_at INTEGER NOT NULL,
     PRIMARY KEY (group_id, node_id)
   )`,
  // v10（1.11.0 任务生命周期 v2，spec §8.1 SQL 逐字改列名对齐 delegations 主键
  // task_id）：delegations 三列（run_no 缺省 NULL = 第 1 次执行，投影层 ?? 1 兜底；
  // submitted_at/accepted_at NULL = 未提交/未验收）+ 干预行表（worker 侧人工请求
  // 经 task.intervene 落档，(delegation_id, status) 索引撑发起方挂单查询；
  // id = worker 本地 human_requests.id 单点生成，不加 FK——delegations 无删除面）。
  `ALTER TABLE delegations ADD COLUMN run_no INTEGER;
   ALTER TABLE delegations ADD COLUMN submitted_at INTEGER;
   ALTER TABLE delegations ADD COLUMN accepted_at INTEGER;
   CREATE TABLE IF NOT EXISTS delegation_interventions (
     id TEXT PRIMARY KEY NOT NULL,
     delegation_id TEXT NOT NULL,
     run_no INTEGER NOT NULL,
     kind TEXT NOT NULL,
     status TEXT NOT NULL,
     payload_json TEXT NOT NULL,
     answer_json TEXT,
     answered_by TEXT,
     answered_at INTEGER,
     created_at INTEGER NOT NULL,
     updated_at INTEGER NOT NULL
   );
   CREATE INDEX IF NOT EXISTS idx_delegation_interventions_delegation
     ON delegation_interventions(delegation_id, status)`,
  // v11（1.16.0 远端会话步 2「请求转发」+ 步 3「直接新建」，spec momo-studio
  // docs/specs/2026-12-30-remote-session-step2-step3-design.md §4.1 SQL；本块是 MIGRATIONS
  // 第 13 条、对应 schema_version 13——「v11」沿用 spec 的块号习惯，与 schema_version 不同名。
  // 设计稿为新库一次性执行的草图；IF NOT EXISTS 按本仓迁移惯例补齐——每次重放容忍，与
  // v9/v10 的 CREATE 同形，resources-ownership 的 v7 仿真重放依赖它）：
  // session_owners = 直接新建远端会话的归属锚（session.open 成功后登记「会话所有者 =
  // 发起方」——与步 1 的委派账本同语义，hub 重启不丢、session.* 两源授权的第二源）；
  // session_interventions = 远端会话的待达人工请求清单（直接新建没有任务行，主节点重连
  // 只能按归属行对账——清单必须活得过 hub 重启，不走内存态）。两表与
  // delegation_interventions 一致：无外键、不级联——组解散不动这两张表（授权每次复核
  // 组成员关系，退组后自然 forbidden）。
  // idx_delegations_session（1.15 既有缺口的收口，0.7.9 未发版并入同一迁移块——
  // 注意对本块不幂等：迁移执行器只跑 current..末条，已应用过本块的开发库（schema_version
  // 已到 13）重开不会重放，索引仍缺——这类开发库需删 hub.db 重建或手动 CREATE INDEX；
  // 生产 0.7.8 → 0.7.9 只执行本块、索引随之建成）：delegations.session_id 是
  // session.send/stop/events 与干预锚两源授权 SQL 的第一过滤键，此前全表扫
  //（0.7.8 起的账本源 SQL 都依赖它）；委派行按任务增长，无索引时每次会话请求
  // 都是 O(全部委派)。
  `CREATE TABLE IF NOT EXISTS session_owners (
   session_id TEXT PRIMARY KEY, group_id TEXT NOT NULL, workspace_name TEXT NOT NULL,
   owner_node_id TEXT NOT NULL, target_node_id TEXT NOT NULL, created_at INTEGER NOT NULL
 );
 CREATE INDEX IF NOT EXISTS idx_session_owners_owner ON session_owners(owner_node_id);
 CREATE TABLE IF NOT EXISTS session_interventions (
   id TEXT PRIMARY KEY, session_id TEXT NOT NULL, kind TEXT NOT NULL, status TEXT NOT NULL,
   payload_json TEXT NOT NULL, answer_json TEXT, answered_by TEXT, answered_at INTEGER,
   created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
 );
 CREATE INDEX IF NOT EXISTS idx_session_interventions_session ON session_interventions(session_id, status);
 CREATE INDEX IF NOT EXISTS idx_delegations_session ON delegations(session_id)`,
];

export function openHubDatabase(dataDir: string): Database.Database {
  mkdirSync(dataDir, { recursive: true });
  const db = new Database(path.join(dataDir, 'hub.db'));
  db.pragma('journal_mode = WAL');
  db.exec('BEGIN');
  try {
    db.exec(`CREATE TABLE IF NOT EXISTS hub_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)`);
    const row = db.prepare(`SELECT value FROM hub_meta WHERE key = 'schema_version'`).get() as { value: string } | undefined;
    const current = row ? Number(row.value) : 0;
    for (let v = current; v < MIGRATIONS.length; v++) {
      db.exec(MIGRATIONS[v]!);
    }
    if (current < MIGRATIONS.length) {
      db.prepare(`INSERT INTO hub_meta (key, value) VALUES ('schema_version', ?)
                  ON CONFLICT(key) DO UPDATE SET value = excluded.value`)
        .run(String(MIGRATIONS.length));
    }
    db.exec('COMMIT');
    return db;
  } catch (err) {
    db.exec('ROLLBACK');
    db.close();
    throw err;
  }
}
