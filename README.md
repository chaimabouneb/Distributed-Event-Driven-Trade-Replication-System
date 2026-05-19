# FinPulse — Prototype Architecture

Copy-Trade Orchestration Platform  
**Équipe 03 — 2CS SIL ESI Alger**

---

## Démarrage rapide

```bash
cp .env.example .env
docker compose up --build
```

API disponible sur `http://localhost:8000`  
Config Service sur `http://localhost:8001`  
Docs Swagger : `http://localhost:8000/docs`

### Tester le pipeline complet

```bash
# Dans un second terminal (Redis doit tourner)
python scripts/test_inject.py --followers 50 --orders 5
```

### Scaler les workers (V4 Master-Slave)

```bash
docker compose up --scale worker=5
```

---

## Correspondance Architecture → Code

| Vue | Style | Fichier(s) |
|-----|-------|------------|
| V1 Couche 4 Présentation | Layered | `presentation/api/main.py` |
| V1 Couche 3 Application | Layered | `application/jurisdiction/`, `application/session/` |
| V1 Couche 2 Domaine (PROTÉGÉE) | Layered | `domain/arbitrage/agent.py`, `domain/risk/`, `domain/strategy/` |
| V1 Couche 1 Infrastructure | Layered | `infrastructure/adapters/`, `infrastructure/audit/`, `infrastructure/regulation/` |
| V1 Interfaces abstraites | Encapsulation | `domain/interfaces.py` |
| V2 Core assets | SPL | `domain/` (non feature-flaggable) |
| V2 Features variables | SPL | `infrastructure/adapters/`, `.env` variables |
| V2 Configurations A/B/C | SPL | `.env.example` sections |
| V3 Pub-Sub | Redis Streams | `workers/worker.py` → `STREAM_ORDERS_IN/OUT` |
| V4 Master-Slave | Workers partitionnés | `workers/worker.py` → `owns_follower()` |
| Config Service | Feature flags | `config/service.py` |

---

## Scénarios de validation (Bass)

### SC-V1 — Ajout bourse OKX (< 2h junior)
- `infrastructure/adapters/__init__.py` : `OKXAdapter` déjà implémenté
- 0 fichier Domaine modifié ✓

### SC-V2 — Juridiction Algérie (0 code modifié)
```bash
# 1. Le fichier JSON existe déjà :
#    infrastructure/regulation/regulations/dz.json
# 2. Activer dans .env :
JURISDICTION_MODE=enabled
REGULATION_SOURCE=dz.json
TERRITORY=DZ
# 3. Relancer :
docker compose up
```
1 fichier JSON créé, 0 code modifié ✓

### SC-V2 — Mode maintenance
```bash
WORKER_COUNT=1
SAMPLE_RATE_MS=1000
docker compose up
```
0 domaine modifié, trading dégradé contrôlé ✓

---

## Structure des dossiers (V1 Layered)

```
finpulse/
├── presentation/        ← Couche 4 : FastAPI, WebSocket, Auth
├── application/         ← Couche 3 : Session, JurisdictionGuard
├── domain/              ← Couche 2 (PROTÉGÉE) : ArbitrageAgent, Risk, Strategy
│   ├── interfaces.py    ← Contrats IExchangeConnector, IAuditRepository...
│   ├── models/          ← Order, Follower, Position, RiskScore
│   ├── arbitrage/       ← ArbitrageAgent (core asset fixe)
│   ├── risk/            ← RiskManager (ACID, non configurable)
│   └── strategy/        ← StrategyEngine, MomentumStrategy, MeanReversionStrategy
├── infrastructure/      ← Couche 1 : Adapters, Audit, Regulation
├── workers/             ← V3/V4 : Redis Streams Consumer Group
├── config/              ← V2 : Config Service, Feature Flags
└── scripts/             ← Outils test + DB init
```

---

## Règles architecturales vérifiables (ArchUnit / import-linter)

```ini
# .importlinter (à ajouter pour CI)
[importlinter]
root_package = finpulse

[importlinter:contract:domain-isolation]
name = Domain must not import Infrastructure
type = forbidden
source_modules = domain
forbidden_modules = infrastructure

[importlinter:contract:infra-no-upward]
name = Infrastructure must not import Application or Presentation  
type = forbidden
source_modules = infrastructure
forbidden_modules = application, presentation
```
