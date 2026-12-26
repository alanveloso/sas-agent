# Benchmarks — `sas-agent`

## Fronteiras

| Pasta | Papel |
|---|---|
| `benchmarks/load/` | Implementação dos experimentos |
| `benchmarks/{lifecycle,mtls,persistence,cold_start}/` | Wrappers por experimento |
| `benchmarks/benchkit/` | Schema + I/O de campanha |
| `artifacts/raw/` | Dados brutos por `campaign_id` |
| `analysis/` | Só lê raw → tabelas/figuras |

## Campanha

Um único runner: `benchmarks/run_campaign.py`. Cobre lifecycle, mTLS, persistência, cold start, fronteira, isolamento, fatorial, concorrência (processo e Docker) e robustez de BandProfile. WInnForum fica no harness à parte.

```bash
export HARNESS_CERTS_DIR=/path/to/Spectrum-Access-System/src/harness/certs
bash benchmarks/load/build_images.sh

.venv/bin/python benchmarks/run_campaign.py --smoke
.venv/bin/python benchmarks/run_campaign.py
```

Saídas em `artifacts/raw/<campaign_id>/` e `artifacts/manifests/<campaign_id>.json`.

Instrumentação de latência: `SAS_TIMING=1` (desligada por padrão na app).


> Prefer `./scripts/evaluate.sh` for the laboratory evaluation workflow. `run_campaign.py` remains a low-level benchkit runner writing under `artifacts/raw/`.

## Cenário integrado de gerenciamento por BandProfile

Estágio opcional, excluído de `all`. Executa três instâncias reais do SAS Agent
com a mesma imagem Docker, mTLS e estado SQLite independente. Compara a
substituição seletiva de C com o reprovisionamento conjunto das três instâncias.
Os perfis sintéticos de C e C' ficam em `benchmarks/integrated_profiles/`.

```bash
export OUT_ROOT="$PWD/evidence/runs/integrated-band-profile"
export CERTS_DIR=/path/to/harness/certs
export IMAGE_TAG=sas-agent:article

./scripts/evaluate.sh preflight
./scripts/evaluate.sh freeze
PREPARE_ONLY=1 ./scripts/evaluate.sh integrated_band_profile
./scripts/evaluate.sh integrated_band_profile

.venv/bin/python analysis/validate_integrated_band_profile.py \
  "$OUT_ROOT/14_integrated_band_profile"
```

O estágio aceita os parâmetros de
`benchmarks/load/integrated_band_profile_bench.py --help`, por exemplo
`--repeats 5 --population-a 1000 --population-b 300 --population-c 133`.
Uma interrupção pode ser retomada executando novamente o mesmo estágio com o
mesmo `OUT_ROOT`; tentativas anteriores são preservadas. Alterações de parâmetros
exigem um novo diretório de campanha.

A retomada repete somente falhas de preparação, falhas do harness, interrupções
externas e timeouts de infraestrutura sem falha prévia do sistema avaliado.
Falhas do sistema, timeouts do sistema, violações e observações inconclusivas
são preservados como resultados. O código de saída 3 indica coleta concluída
com resultados experimentais desfavoráveis ou inconclusivos. O validador informa
separadamente `integrity` e `functional_outcome`.

As métricas comparáveis de A e B ficam em `logical_agents.csv`. As definições
temporais e de continuidade são registradas em `metric_definitions`, no plano
e no manifesto. A comparação pareada em `comparison.csv` informa a elegibilidade
e o motivo de exclusão de cada métrica.
