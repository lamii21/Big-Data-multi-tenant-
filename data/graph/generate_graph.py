#!/usr/bin/env python3
"""Générateur du graphe multi-tenant utilisateurs–rôles–ressources (Partie 6).

Le sujet demande de « générer des jeux de sommets users, roles et resources, puis
les relations HAS_ROLE, CAN_ACCESS et éventuellement ACCESSED ». Ce script produit,
de façon déterministe (--seed), deux fichiers JSON Lines :

  vertices.jsonl  id, tenant_id, type (user|role|resource), name, attributs
  edges.jsonl     src, dst, relationship (HAS_ROLE|CAN_ACCESS|ACCESSED), tenant_id, weight

Identifiants stables et sans collision entre entreprises : <tenant>:<U|R|S>:<code>
(ex. T01:U:0007, T01:R:admin, T01:S:0003). Le préfixe tenant rend impossible qu'un
même identifiant désigne deux sommets de deux clients différents.

Les anomalies sont INJECTÉES volontairement et listées dans anomalies_injected.json
(vérité terrain). Elle sert à vérifier la pertinence des règles d'alerte de la
Partie 6.6 : une règle utile retrouve ces cas sans noyer l'analyste sous les faux
positifs.

  python3 data/graph/generate_graph.py            # -> data/generated/graph/
"""
from __future__ import annotations

import argparse
import json
import random
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / "generated" / "graph"

TENANTS = {  # id : (nom, utilisateurs, ressources)
    "T01": ("Atlas Retail", 150, 30),
    "T02": ("Medina Health", 100, 24),
    "T03": ("Sahara Logistics", 70, 18),
    "T04": ("Oasis Edu", 40, 12),
}
ROLES = ["admin", "developer", "analyst", "support", "finance", "auditor", "ops", "viewer"]
DEPARTMENTS = {  # département -> rôle principal
    "engineering": "developer", "data": "analyst", "customer-care": "support",
    "finance": "finance", "it": "ops", "compliance": "auditor", "management": "viewer",
}
DEPT_WEIGHTS = [30, 15, 25, 10, 8, 4, 8]
RESOURCE_KINDS = ["database", "bucket", "api", "dashboard", "repository", "secret-store"]
# Ressources publiques (accessibles à tous via le rôle viewer) : cas légitime
# d'une ressource très accessible, utile pour discuter les faux positifs.
PUBLIC = ["wiki", "status-dashboard"]


def build(seed: int):
    rng = random.Random(seed)
    vertices, edges, truth = [], [], []

    def v(tid, typ, code, name, **attrs):
        vid = f"{tid}:{ {'user': 'U', 'role': 'R', 'resource': 'S'}[typ] }:{code}".replace(" ", "")
        vertices.append({"id": vid, "tenant_id": tid, "type": typ, "name": name, **attrs})
        return vid

    def e(src, dst, rel, weight=1):
        edges.append({"src": src, "dst": dst, "relationship": rel,
                      "tenant_id": src.split(":")[0], "weight": weight})

    ids = {}
    for tid, (tname, n_users, n_res) in TENANTS.items():
        roles = {r: v(tid, "role", r, r) for r in ROLES}
        res = []
        for i in range(1, n_res + 1):
            if i <= len(PUBLIC):
                name, kind, sens = PUBLIC[i - 1], "dashboard" if i == 2 else "api", "public"
            else:
                kind = rng.choice(RESOURCE_KINDS)
                sens = "high" if kind in ("secret-store", "database") and rng.random() < 0.6 else \
                       rng.choice(["low", "medium"])
                name = f"{kind}-{i:02d}"
            res.append(v(tid, "resource", f"{i:04d}", name, kind=kind, sensitivity=sens))
        users = []
        for i in range(1, n_users + 1):
            dept = rng.choices(list(DEPARTMENTS), weights=DEPT_WEIGHTS)[0]
            users.append((v(tid, "user", f"{i:04d}", f"user{i:04d}@{tname.split()[0].lower()}",
                            department=dept), dept))
        ids[tid] = {"roles": roles, "res": res, "users": users}

        # CAN_ACCESS : permissions des rôles
        meta = {x["id"]: x for x in vertices if x["tenant_id"] == tid}
        sensitive = [r for r in res if meta[r].get("sensitivity") == "high"]
        perms = {
            "admin": set(sensitive) | set(rng.sample(res[2:], k=min(4, len(res) - 2))),
            "viewer": set(res[:2]),
        }
        for r in ROLES:
            if r not in perms:
                perms[r] = set(rng.sample(res[2:], k=rng.randint(3, 6))) | {res[0]}
        for r, targets in perms.items():
            for t in sorted(targets):
                e(roles[r], t, "CAN_ACCESS")

        # HAS_ROLE : rôle du département, parfois viewer, quelques admins
        n_admins = max(2, n_users // 40)
        for k, (u, dept) in enumerate(users):
            granted = {DEPARTMENTS[dept]}
            if rng.random() < 0.25:
                granted.add("viewer")
            if k < n_admins:
                granted.add("admin")
            for r in sorted(granted):
                e(u, roles[r], "HAS_ROLE")
            # ACCESSED : accès observés (journaux agrégés), dans les permissions
            allowed = sorted(set().union(*(perms[r] for r in granted)))
            for t in rng.sample(allowed, k=min(len(allowed), rng.randint(1, 4))):
                e(u, t, "ACCESSED", weight=rng.randint(1, 40))
        ids[tid]["perms"] = perms

    # ------------------------------------------------------------- anomalies --
    def add_truth(kind, tenant, subject, detail):
        truth.append({"kind": kind, "tenant_id": tenant, "subject": subject, "detail": detail})

    # A1 cumul de rôles (T01, T03)
    for tid, idx, n in (("T01", 6, 6), ("T03", 11, 5)):
        u = ids[tid]["users"][idx][0]
        have = {d for s, d, rel, *_ in [(x["src"], x["dst"], x["relationship"]) for x in edges]
                if s == u and rel == "HAS_ROLE"}
        for r in ROLES[:n]:
            rid = ids[tid]["roles"][r]
            if rid not in have:
                e(u, rid, "HAS_ROLE")
        add_truth("role_accumulation", tid, u, f"au moins {n} rôles : {', '.join(ROLES[:n])}")

    # A2 ressource sensible accordée à tous les rôles (T02)
    target = ids["T02"]["res"][4]
    for r, rid in ids["T02"]["roles"].items():
        if target not in ids["T02"]["perms"][r]:
            e(rid, target, "CAN_ACCESS")
    for v_ in vertices:
        if v_["id"] == target:
            v_["sensitivity"] = "high"; v_["name"] = "customer-records-db"; v_["kind"] = "database"
    add_truth("access_concentration", "T02", target, "base sensible accessible par les 8 rôles")

    # A3 liens inter-tenant non autorisés
    u = ids["T02"]["users"][14][0]
    e(u, ids["T04"]["roles"]["admin"], "HAS_ROLE")
    add_truth("cross_tenant", "T02", u, "utilisateur T02 rattaché au rôle admin de T04")
    r = ids["T03"]["roles"]["ops"]
    e(r, ids["T01"]["res"][3], "CAN_ACCESS")
    add_truth("cross_tenant", "T03", r, "rôle ops de T03 autorisé sur une ressource de T01")

    # A4 accès observé sans permission (contournement) (T01)
    u, dept = ids["T01"]["users"][41]
    secret = next(x["id"] for x in vertices if x["tenant_id"] == "T01" and x["type"] == "resource"
                  and x.get("sensitivity") == "high"
                  and x["id"] not in set().union(ids["T01"]["perms"][DEPARTMENTS[dept]],
                                                 ids["T01"]["perms"]["viewer"]))
    e(u, secret, "ACCESSED", weight=57)
    add_truth("access_without_permission", "T01", u, f"57 accès à {secret} sans chemin de rôle")

    # A5 sommets isolés (T04) : compte orphelin et ressource dormante
    orphan = v("T04", "user", "9001", "contractor-left@oasis", department="external")
    dormant = v("T04", "resource", "9001", "legacy-backup-bucket", kind="bucket", sensitivity="high")
    add_truth("isolated_vertex", "T04", orphan, "compte sans rôle ni accès")
    add_truth("isolated_vertex", "T04", dormant, "ressource sensible sans aucune permission")

    return vertices, edges, truth


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=2026)
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    vertices, edges, truth = build(args.seed)
    ids = [x["id"] for x in vertices]
    assert len(ids) == len(set(ids)), "collision d'identifiants"
    args.out.mkdir(parents=True, exist_ok=True)
    for name, rows in (("vertices", vertices), ("edges", edges)):
        with (args.out / f"{name}.jsonl").open("w", encoding="utf-8") as f:
            for r in rows:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    (args.out / "anomalies_injected.json").write_text(json.dumps(truth, indent=2, ensure_ascii=False),
                                                      encoding="utf-8")
    by_type = {}
    for x in vertices:
        by_type[(x["tenant_id"], x["type"])] = by_type.get((x["tenant_id"], x["type"]), 0) + 1
    rels = {}
    for x in edges:
        rels[x["relationship"]] = rels.get(x["relationship"], 0) + 1
    print(f"sommets={len(vertices)} arêtes={len(edges)} relations={rels} anomalies={len(truth)}")
    for k in sorted(by_type):
        print(f"  {k[0]} {k[1]:<9} {by_type[k]}")


if __name__ == "__main__":
    main()
