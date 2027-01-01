#!/usr/bin/env python3
"""Sync study notes from the local workspaces into this Hugo site.

Reads the markdown documents listed in MANIFEST from DOCS_ROOT (default D:/),
and for each one:
  - extracts the first `# ` heading as the page title and removes it from the body
  - rewrites links to other published docs into their site URLs
  - rewrites local image paths into /images/... and copies the assets to static/
  - generates YAML front matter (date from file mtime, category/tags/series from manifest)
  - writes content/posts/<section>/<slug>.md

Re-run any time the source documents change:  python scripts/sync_docs.py
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parent.parent
DOCS_ROOT = Path(os.environ.get("DOCS_ROOT", "D:/"))
CONTENT_POSTS = ROOT / "content" / "posts"
STATIC_IMAGES = ROOT / "static" / "images"

# Local image path prefix (relative to a doc) -> site path prefix
IMAGE_REWRITES = [
    ("images/mysql-btree/", "/images/mysql-btree/"),
    ("docs/images/", "/images/kafka/"),
    ("diagrams/", "/images/netty/diagrams/"),
]

MYSQL_SRC = "MySQL/mysql-server-trunk/mysql-server-trunk"
KAFKA_SRC = "Kafka/kafka-3.7.0-src/kafka-3.7.0-src"
JVM_SRC = "JVM/jdk-master/doc"
SPRING_BOOT_SRC = "Spring/spring-boot-main/docs"
SPRING_KAFKA_SRC = "Spring/spring-kafka/docs"
FLINK_CDC_SRC = "Flink-CDC/flink-cdc/notes"
REDIS_SRC = "Redis/redis-3.0-annotated/docs"
OLR_SRC = "OpenLogReplicator/OpenLogReplicator/docs"
MBC_SRC = "OpenLogReplicator/mysql-binlog-connector-java/docs"
SEATUNNEL_SRC = "Seatunnal/docs"
BOOKKEEPER_SRC = "bookkeeper/bookkeeper/docs"
ZOOKEEPER_SRC = "zookeeper/zookeeper"
NETTY_SRC = "Netty/netty/docs"

MANIFEST = [
    # ---------------- MySQL / InnoDB ----------------
    dict(src=f"{MYSQL_SRC}/InnoDB_BTree_with_Source.md", section="mysql", slug="innodb-btree",
         category="MySQL", tags=["InnoDB", "B+Tree", "MySQL", "源码"],
         series="庖丁解 MySQL 源码整理",
         assets=[("images/mysql-btree/*", "images/mysql-btree")]),
    dict(src=f"{MYSQL_SRC}/InnoDB_Buffer_Pool_with_Source.md", section="mysql", slug="innodb-buffer-pool",
         category="MySQL", tags=["InnoDB", "Buffer Pool", "MySQL", "源码"],
         series="庖丁解 MySQL 源码整理",
         assets=[("images/mysql-btree/*", "images/mysql-btree")]),
    dict(src=f"{MYSQL_SRC}/InnoDB_Lock_with_Source.md", section="mysql", slug="innodb-lock",
         category="MySQL", tags=["InnoDB", "锁", "MySQL", "源码"],
         series="庖丁解 MySQL 源码整理",
         assets=[("images/mysql-btree/*", "images/mysql-btree")]),
    dict(src=f"{MYSQL_SRC}/InnoDB_Redo_Log_with_Source.md", section="mysql", slug="innodb-redo-log",
         category="MySQL", tags=["InnoDB", "Redo Log", "MySQL", "源码"],
         series="庖丁解 MySQL 源码整理",
         assets=[("images/mysql-btree/*", "images/mysql-btree")]),
    dict(src=f"{MYSQL_SRC}/InnoDB_Undo_Log_with_Source.md", section="mysql", slug="innodb-undo-log",
         category="MySQL", tags=["InnoDB", "Undo Log", "MySQL", "源码"],
         series="庖丁解 MySQL 源码整理",
         assets=[("images/mysql-btree/*", "images/mysql-btree")]),
    dict(src=f"{MYSQL_SRC}/MySQL_Binlog_with_Source.md", section="mysql", slug="mysql-binlog",
         category="MySQL", tags=["MySQL", "Binlog", "源码"],
         series="庖丁解 MySQL 源码整理",
         assets=[("images/mysql-btree/*", "images/mysql-btree")]),
    dict(src=f"{MYSQL_SRC}/MySQL_Interview_QA_with_Source.md", section="mysql", slug="mysql-interview-qa",
         category="MySQL", tags=["MySQL", "InnoDB", "面试", "源码"]),

    # ---------------- Kafka ----------------
    dict(src=f"{KAFKA_SRC}/kafka-producer-send-flow.md", section="kafka", slug="kafka-producer-send-flow",
         category="Kafka", tags=["Kafka", "生产者", "源码"], series="Kafka 3.7.0 源码剖析"),
    dict(src=f"{KAFKA_SRC}/kafka-consumer-poll-flow.md", section="kafka", slug="kafka-consumer-poll-flow",
         category="Kafka", tags=["Kafka", "消费者", "源码"], series="Kafka 3.7.0 源码剖析"),
    dict(src=f"{KAFKA_SRC}/kafka-high-throughput-io.md", section="kafka", slug="kafka-high-throughput-io",
         category="Kafka", tags=["Kafka", "高吞吐", "源码"], series="Kafka 3.7.0 源码剖析"),
    dict(src=f"{KAFKA_SRC}/kafka-leader-election.md", section="kafka", slug="kafka-leader-election",
         category="Kafka", tags=["Kafka", "Leader 选举", "源码"], series="Kafka 3.7.0 源码剖析",
         assets=[("docs/images/partition-replica-logical-physical.png", "images/kafka")]),
    dict(src=f"{KAFKA_SRC}/kafka-cluster-crash-recovery.md", section="kafka", slug="kafka-cluster-crash-recovery",
         category="Kafka", tags=["Kafka", "故障恢复", "ZooKeeper"], series="Kafka 3.7.0 源码剖析"),
    dict(src=f"{KAFKA_SRC}/kafka-interview-questions.md", section="kafka", slug="kafka-interview-questions",
         category="Kafka", tags=["Kafka", "面试", "源码"]),

    # ---------------- Netty ----------------
    dict(src=f"{NETTY_SRC}/netty-interview-4.2.md", section="netty", slug="netty-interview-4-2",
         category="Netty", tags=["Netty", "面试", "源码"],
         assets=[("diagrams/*.svg", "images/netty/diagrams")]),

    # ---------------- JVM ----------------
    dict(src=f"{JVM_SRC}/JVM_Interview_QA_with_Source.md", section="jvm", slug="jvm-interview-qa",
         category="JVM", tags=["JVM", "HotSpot", "面试", "源码"]),

    # ---------------- Spring ----------------
    dict(src=f"{SPRING_BOOT_SRC}/spring-boot-interview.md", section="spring", slug="spring-boot-interview",
         category="Spring", tags=["Spring Boot", "Spring", "面试", "源码"]),
    dict(src=f"{SPRING_BOOT_SRC}/spring-cloud-guide.md", section="spring", slug="spring-cloud-guide",
         category="Spring", tags=["Spring Cloud", "微服务"]),
    dict(src=f"{SPRING_KAFKA_SRC}/spring-kafka-listener-call-stack.md", section="spring", slug="spring-kafka-listener-call-stack",
         category="Spring", tags=["Spring Kafka", "Kafka", "源码"]),

    # ---------------- Flink CDC ----------------
    dict(src=f"{FLINK_CDC_SRC}/flink-cdc-mysql-cdc.md", section="flink-cdc", slug="flink-cdc-mysql",
         category="Flink CDC", tags=["Flink CDC", "MySQL", "CDC", "源码"], series="Flink CDC 连接器源码解析"),
    dict(src=f"{FLINK_CDC_SRC}/flink-cdc-postgresql-cdc.md", section="flink-cdc", slug="flink-cdc-postgresql",
         category="Flink CDC", tags=["Flink CDC", "PostgreSQL", "CDC", "源码"], series="Flink CDC 连接器源码解析"),
    dict(src=f"{FLINK_CDC_SRC}/flink-cdc-oracle-cdc.md", section="flink-cdc", slug="flink-cdc-oracle",
         category="Flink CDC", tags=["Flink CDC", "Oracle", "CDC", "源码"], series="Flink CDC 连接器源码解析"),

    # ---------------- Redis ----------------
    dict(src=f"{REDIS_SRC}/redis-interview-complete.md", section="redis", slug="redis-interview-complete",
         category="Redis", tags=["Redis", "面试", "源码"]),
    dict(src=f"{REDIS_SRC}/redis-interview-plain-language.md", section="redis", slug="redis-interview-plain-language",
         category="Redis", tags=["Redis", "面试", "图解"]),
    dict(src=f"{REDIS_SRC}/redis-persistence-eviction-interview.md", section="redis", slug="redis-persistence-eviction",
         category="Redis", tags=["Redis", "持久化", "内存淘汰", "面试"]),

    # ---------------- SeaTunnel ----------------
    dict(src=f"{SEATUNNEL_SRC}/SeaTunnel_CDC原理与流程_MySQL_PostgreSQL_Oracle_v1.md", section="seatunnel", slug="seatunnel-cdc-overview",
         category="SeaTunnel", tags=["SeaTunnel", "CDC", "源码"], series="SeaTunnel CDC 源码解析"),
    dict(src=f"{SEATUNNEL_SRC}/SeaTunnel_CDC_MySQL分册_v1.md", section="seatunnel", slug="seatunnel-cdc-mysql",
         category="SeaTunnel", tags=["SeaTunnel", "MySQL", "CDC", "源码"], series="SeaTunnel CDC 源码解析"),
    dict(src=f"{SEATUNNEL_SRC}/SeaTunnel_CDC_PostgreSQL分册_v1.md", section="seatunnel", slug="seatunnel-cdc-postgresql",
         category="SeaTunnel", tags=["SeaTunnel", "PostgreSQL", "CDC", "源码"], series="SeaTunnel CDC 源码解析"),
    dict(src=f"{SEATUNNEL_SRC}/SeaTunnel_CDC_Oracle分册_v1.md", section="seatunnel", slug="seatunnel-cdc-oracle",
         category="SeaTunnel", tags=["SeaTunnel", "Oracle", "CDC", "源码"], series="SeaTunnel CDC 源码解析"),

    # ---------------- CDC: OpenLogReplicator / mysql-binlog-connector-java ----------------
    dict(src=f"{OLR_SRC}/openlogreplicator-parser-decode.md", section="cdc", slug="openlogreplicator-parser-decode",
         category="CDC", tags=["OpenLogReplicator", "Oracle", "CDC", "源码"]),
    dict(src=f"{MBC_SRC}/complete-guide.md", section="cdc", slug="mysql-binlog-connector-complete-guide",
         category="CDC", tags=["mysql-binlog-connector-java", "MySQL", "Binlog", "源码"], series="mysql-binlog-connector-java 源码解析"),
    dict(src=f"{MBC_SRC}/overall-flow.md", section="cdc", slug="mysql-binlog-connector-overall-flow",
         category="CDC", tags=["mysql-binlog-connector-java", "MySQL", "Binlog", "源码"], series="mysql-binlog-connector-java 源码解析"),
    dict(src=f"{MBC_SRC}/gtid-parsing-chain.md", section="cdc", slug="mysql-binlog-connector-gtid-parsing-chain",
         category="CDC", tags=["mysql-binlog-connector-java", "MySQL", "GTID", "源码"], series="mysql-binlog-connector-java 源码解析"),
    dict(src=f"{MBC_SRC}/transaction-payload-gtid-handling.md", section="cdc", slug="mysql-binlog-connector-transaction-payload",
         category="CDC", tags=["mysql-binlog-connector-java", "MySQL", "GTID", "源码"], series="mysql-binlog-connector-java 源码解析"),
    dict(src=f"{MBC_SRC}/commit-order-writeset-java.md", section="cdc", slug="mysql-binlog-connector-commit-order-writeset",
         category="CDC", tags=["mysql-binlog-connector-java", "MySQL", "并行复制", "源码"], series="mysql-binlog-connector-java 源码解析"),

    # ---------------- BookKeeper ----------------
    dict(src=f"{BOOKKEEPER_SRC}/bookkeeper-storage-architecture.md", section="bookkeeper", slug="bookkeeper-storage-architecture",
         category="BookKeeper", tags=["BookKeeper", "存储", "源码"]),

    # ---------------- ZooKeeper ----------------
    dict(src=f"{ZOOKEEPER_SRC}/ARCHITECTURE.md", section="zookeeper", slug="zookeeper-architecture",
         category="ZooKeeper", tags=["ZooKeeper", "架构", "源码"], series="ZooKeeper 源码解析"),
    dict(src=f"{ZOOKEEPER_SRC}/CLIENT_SERVER_FLOW.md", section="zookeeper", slug="zookeeper-client-server-flow",
         category="ZooKeeper", tags=["ZooKeeper", "源码"], series="ZooKeeper 源码解析"),
    dict(src=f"{ZOOKEEPER_SRC}/DESIGN_PATTERNS.md", section="zookeeper", slug="zookeeper-design-patterns",
         category="ZooKeeper", tags=["ZooKeeper", "设计题"]),
    dict(src=f"{ZOOKEEPER_SRC}/INTERVIEW.md", section="zookeeper", slug="zookeeper-interview",
         category="ZooKeeper", tags=["ZooKeeper", "面试", "源码"]),

    # ---------------- 算法 ----------------
    dict(src=f"{ZOOKEEPER_SRC}/leetcode-100-memory-guide.md", section="algo", slug="leetcode-100-memory-guide",
         category="算法", tags=["LeetCode", "算法", "面试"]),
]

LINK_RE = re.compile(r'(!?\[[^\]]*\]\()([^)\s]+)((?:\s+"[^"]*")?\))')
TOC_RE = re.compile(r"^\s{0,3}#{1,3}\s+.*(目录|Contents|Table of Contents)|^\s*\*\*(本文)?目录\*\*")
FENCE_RE = re.compile(r"^\s*(```|~~~)")

# Reading order inside each category on the homepage directory.
# Series members share consecutive ascending numbers; standalone posts come last.
ORDER = {
    "innodb-btree": 1, "innodb-buffer-pool": 2, "innodb-lock": 3,
    "innodb-redo-log": 4, "innodb-undo-log": 5, "mysql-binlog": 6,
    "mysql-interview-qa": 10,
    "kafka-producer-send-flow": 1, "kafka-consumer-poll-flow": 2, "kafka-high-throughput-io": 3,
    "kafka-leader-election": 4, "kafka-cluster-crash-recovery": 5, "kafka-interview-questions": 10,
    "netty-interview-4-2": 1,
    "jvm-interview-qa": 1,
    "spring-boot-interview": 1, "spring-cloud-guide": 2, "spring-kafka-listener-call-stack": 3,
    "flink-cdc-mysql": 1, "flink-cdc-postgresql": 2, "flink-cdc-oracle": 3,
    "redis-interview-complete": 1, "redis-interview-plain-language": 2, "redis-persistence-eviction": 3,
    "seatunnel-cdc-overview": 1, "seatunnel-cdc-mysql": 2, "seatunnel-cdc-postgresql": 3, "seatunnel-cdc-oracle": 4,
    "openlogreplicator-parser-decode": 1,
    "mysql-binlog-connector-complete-guide": 2, "mysql-binlog-connector-overall-flow": 3,
    "mysql-binlog-connector-gtid-parsing-chain": 4, "mysql-binlog-connector-transaction-payload": 5,
    "mysql-binlog-connector-commit-order-writeset": 6,
    "bookkeeper-storage-architecture": 1,
    "zookeeper-architecture": 1, "zookeeper-client-server-flow": 2,
    "zookeeper-interview": 3, "zookeeper-design-patterns": 4,
    "leetcode-100-memory-guide": 1,
}


def page_url(entry: dict) -> str:
    return f"/posts/{entry['section']}/{entry['slug']}/"


def split_frontmatter(title: str, dt: datetime, entry: dict, show_toc: bool | None) -> str:
    def q(s: str) -> str:
        return json.dumps(s, ensure_ascii=False)

    lines = ["---", f"title: {q(title)}", f"date: {dt.isoformat(timespec='seconds')}",
             f"lastmod: {dt.isoformat(timespec='seconds')}", "draft: false",
             f"categories: [{q(entry['category'])}]",
             "tags: [" + ", ".join(q(t) for t in entry["tags"]) + "]"]
    if entry.get("series"):
        lines.append(f"series: [{q(entry['series'])}]")
    if entry.get("order") is not None:
        lines.append(f"order: {entry['order']}")
    if show_toc is not None:
        lines.append(f"ShowToc: {'true' if show_toc else 'false'}")
    lines.append("---")
    return "\n".join(lines)


def rewrite_target(target: str, doc_dir: Path, doc_map_name: dict, doc_map_abs: dict, warnings: list) -> str:
    if target.startswith(("http://", "https://", "mailto:", "#", "data:")):
        return target
    base, frag = target, ""
    if "#" in target:
        base, frag = target.split("#", 1)
        frag = "#" + frag
    if not base:
        return target

    low = base.lower()
    # file:///D:/... links (source workspace references)
    if low.startswith("file:///"):
        path_part = unquote(base[len("file:///"):]).replace("\\", "/")
        name = path_part.rsplit("/", 1)[-1].lower()
        if name.endswith(".md") and name in doc_map_name:
            return doc_map_name[name] + frag
        warnings.append(f"  [warn] unresolved file link: {target}")
        return target

    rel = unquote(base).replace("\\", "/")
    if rel.startswith("/"):
        return target
    r = rel[2:] if rel.startswith("./") else rel

    # local image assets -> site path
    for pre, rep in IMAGE_REWRITES:
        if r.startswith(pre):
            return rep + r[len(pre):] + frag

    if r.lower().endswith(".md"):
        abs_target = os.path.normpath(str(doc_dir / r.replace("/", os.sep))).lower().replace("\\", "/")
        if abs_target in doc_map_abs:
            return doc_map_abs[abs_target] + frag
        name = r.rsplit("/", 1)[-1].lower()
        if name in doc_map_name:
            return doc_map_name[name] + frag
        warnings.append(f"  [warn] unresolved md link: {target}")
        return target

    return target


def transform(entry: dict, doc_dir: Path, doc_map_name: dict, doc_map_abs: dict, warnings: list) -> tuple[str, str, int]:
    raw = (DOCS_ROOT / entry["src"]).read_text(encoding="utf-8-sig")
    raw = raw.replace("\r\n", "\n").replace("\r", "\n")
    lines = raw.split("\n")

    # title = first H1
    title, title_idx = None, None
    for i, line in enumerate(lines[:40]):
        if line.startswith("# "):
            title = line[2:].strip()
            title_idx = i
            break
    if title is None:
        title = entry["slug"]
        warnings.append(f"  [warn] no H1 found in {entry['src']}, using slug as title")
    title = re.sub(r"`([^`]*)`", r"\1", title).strip()

    body_lines = lines[title_idx + 1:] if title_idx is not None else lines
    while body_lines and not body_lines[0].strip():
        body_lines.pop(0)

    # detect manual TOC within first 150 non-code lines
    has_manual_toc = False
    fence = False
    for line in body_lines[:220]:
        if FENCE_RE.match(line):
            fence = not fence
            continue
        if not fence and TOC_RE.match(line):
            has_manual_toc = True
            break

    out_lines, in_fence, mermaid_blocks = [], False, 0
    for line in body_lines:
        if FENCE_RE.match(line):
            if not in_fence and line.strip().startswith("```mermaid"):
                mermaid_blocks += 1
            in_fence = not in_fence
            out_lines.append(line)
            continue
        if in_fence or "](" not in line:
            out_lines.append(line)
            continue
        out_lines.append(LINK_RE.sub(lambda m: m.group(1) + rewrite_target(m.group(2), doc_dir, doc_map_name, doc_map_abs, warnings) + m.group(3), line))
    body = "\n".join(out_lines).rstrip() + "\n"

    mtime = (DOCS_ROOT / entry["src"]).stat().st_mtime
    dt = datetime.fromtimestamp(mtime).astimezone()
    fm = split_frontmatter(title, dt, entry, show_toc=False if has_manual_toc else None)
    return fm + "\n" + body, title, mermaid_blocks


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    if not DOCS_ROOT.exists():
        print(f"DOCS_ROOT not found: {DOCS_ROOT}", file=sys.stderr)
        return 1

    doc_map_name, doc_map_abs = {}, {}
    for e in MANIFEST:
        url = page_url(e)
        doc_map_name[Path(e["src"]).name.lower()] = url
        abs_key = os.path.normpath(str(DOCS_ROOT / e["src"])).lower().replace("\\", "/")
        doc_map_abs[abs_key] = url

    # clean previously generated posts (keep _index.md) and managed images
    for p in CONTENT_POSTS.rglob("*.md"):
        if p.name != "_index.md":
            p.unlink()
    for d in list(CONTENT_POSTS.iterdir()) if CONTENT_POSTS.exists() else []:
        if d.is_dir() and not any(d.iterdir()):
            d.rmdir()
    if STATIC_IMAGES.exists():
        shutil.rmtree(STATIC_IMAGES)

    warnings: list[str] = []
    total_mermaid = 0
    missing = []
    for e in MANIFEST:
        e["order"] = ORDER.get(e["slug"], 99)
        src = DOCS_ROOT / e["src"]
        if not src.exists():
            missing.append(str(src))
            continue
        out_dir = CONTENT_POSTS / e["section"]
        out_dir.mkdir(parents=True, exist_ok=True)
        text, title, mm = transform(e, src.parent, doc_map_name, doc_map_abs, warnings)
        (out_dir / f"{e['slug']}.md").write_text(text, encoding="utf-8", newline="\n")
        total_mermaid += mm
        print(f"[{e['section']}/{e['slug']}] {title}  (mermaid: {mm})")

        for pattern, dest_rel in e.get("assets", []):
            dest_dir = ROOT / "static" / dest_rel
            dest_dir.mkdir(parents=True, exist_ok=True)
            for f in src.parent.glob(pattern):
                if f.is_file():
                    shutil.copy2(f, dest_dir / f.name)

    print(f"\nSynced {len(MANIFEST) - len(missing)}/{len(MANIFEST)} docs, {total_mermaid} mermaid diagrams.")
    if missing:
        print("Missing sources:")
        for m in missing:
            print("  " + m)
    if warnings:
        seen = set()
        uniq = [w for w in warnings if not (w in seen or seen.add(w))]
        print(f"\nWarnings ({len(uniq)}):")
        for w in uniq[:40]:
            print(w)
    return 0 if not missing else 2


if __name__ == "__main__":
    sys.exit(main())
