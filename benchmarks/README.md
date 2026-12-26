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

## Imagem Docker de avaliação

A imagem padrão é `sas-agent:evaluation`. `IMAGE_TAG` permite selecionar outra
imagem no fluxo de avaliação; `SAS_IMAGE` seleciona a imagem usada pelo harness
WInnForum com `docker-compose.frozen-evaluation.yml`. Os coletores aceitam
`--image`, e o coletor de recuperação SQLite também aceita `SAS_RECOVERY_IMAGE`.
A verificação independente do computador aceita `EVALUATION_IMAGE` (com suporte
à variável anterior `ARTICLE_IMAGE`).

Para reutilizar a imagem histórica local em uma execução futura, verifique
primeiro o ID e confirme que a tag de destino ainda não aponta para outra imagem:

```bash
(
  set -euo pipefail
  expected=sha256:43923a1c64a3944143eeccf093654af15b54de88e63754774394b42359b42e4e
  actual=$(docker image inspect --format '{{.Id}}' "$expected")
  test "$actual" = "$expected"
  if existing=$(docker image inspect --format '{{.Id}}' sas-agent:evaluation 2>/dev/null); then
    test "$existing" = "$expected"
  fi
  docker tag "$expected" sas-agent:evaluation
  test "$(docker image inspect --format '{{.Id}}' sas-agent:evaluation)" = "$expected"
)
export IMAGE_TAG=sas-agent:evaluation
```

Esse procedimento adiciona uma tag à mesma imagem local, preservando a tag
anterior e dispensando reconstrução ou download. Antes de executar a campanha,
a imagem ainda deve ser aprovada pela auditoria do computador. A comparação
histórica registra separadamente as tags e os IDs: tags diferentes com o mesmo
ID indicam a mesma imagem; IDs diferentes indicam imagens distintas. Os
protocolos congelados continuam exigindo a tag e o ID registrados no congelamento.

Os alvos `make evaluation-smoke` e `make evaluation-run` executam a suíte
preexistente de `benchmarks/run_campaign.py`, respectivamente com `--smoke` e
`--allow-dirty`. O pipeline de quatro experimentos e 180 execuções utiliza
`./scripts/evaluate.sh pipeline`.

## Pipeline de avaliação experimental

Fluxo independente de `all`. Para uma **nova** campanha autorizada, use a `main`
sem mudanças rastreadas, Python 3.11 com as dependências do projeto e dos
benchmarks, Docker local, imagem já construída e certificados de laboratório
fora de `OUT_ROOT`. Não há instalação, build ou emissão automática de certificados
de laboratório. Na raiz do repositório:

```bash
export PY="$PWD/.venv/bin/python" IMAGE_TAG=sas-agent:evaluation
export CERTS_DIR="$PWD/certs/harness" WAIT_FOR_STABILITY=1
export OUT_ROOT="$PWD/evidence/runs/evaluation-$(date -u +%Y%m%dT%H%M%SZ)"
./scripts/evaluate.sh pipeline plan
./scripts/evaluate.sh pipeline run
```

`plan` não exige a `main` nem cria arquivos. Guarde o valor de `OUT_ROOT`.
Em vez de `run`, é possível executar, na ordem, `pipeline prepare`,
`pipeline tests`, `pipeline collect`, `pipeline analyze` e
`pipeline validate` pelo mesmo ponto de entrada. Só `prepare` e `run`
iniciam campanhas; aceitam uma auditoria prévia em `00_host_audit/`.

- `prepare` audita o host, exige admissão e preflight, congela o protocolo e
  prepara os quatro planos sem medições. O congelamento histórico compara
  arquivos da imagem em contêineres efêmeros.
- `tests` faz uma descoberta única, incluindo segurança. Reserve a porta 19991
  e o nome `sas-http-sqlite-recovery-smoke`: a suíte usa Docker, reinício
  forçado, TLS, PKI e SQLite temporários. Só a ausência documentada dos logs
  locais WInnForum admite skip. Se falhar, examine `logs/` e `01_tests/` e
  repita `tests` explicitamente antes da coleta.
- `collect` exige testes aprovados e nova admissão térmica e de integridade por
  estágio: BandProfile (10), provisionamento (60), revogação (30) e polling
  (80). Use `WAIT_FOR_STABILITY=0` para admissão imediata. Não execute em
  paralelo outros fluxos que usem os mesmos recursos.
- `status` consulta o progresso sem travar a campanha. Após interrupção, use
  `./scripts/evaluate.sh pipeline resume` com a mesma raiz, imagem,
  certificados e commit. Não altere os planos nem apague tentativas. Apenas
  após corrigir e revisar uma divergência de imagem no experimento de provisionamento, use
  `pipeline resume --recover-image-mismatch 'justificativa sem segredos'`.
- Se a coleta integrada terminou antes de uma interrupção na publicação do
  apontador ou da validação, `pipeline resume` reexecuta somente o validador
  oficial, desde que as evidências estejam completas e íntegras. Os artefatos
  derivados anteriores ficam em `meta/recovery/`. Alterações após a certificação
  ou ambiguidades entre tentativas exigem revisão manual.
- `analyze` reutiliza análises verificadas. `analyze --partial` separa análises
  de estágios completos de uma campanha parcial; `analyze --regenerate` cria
  novas versões. A análise histórica lê `evidence/experiments/lifecycle/`.
  `validate` exige as 180 observações retidas e as análises completas e grava
  `manifest.json` e `checksums.sha256` em `meta/validation/<versão>/`.
  A verificação dos hashes é relativa a `OUT_ROOT`. Não há publicação automática.

## Auditoria do computador experimental

Estágios opcionais, fora de `all`. Funcionam também com o ambiente parcialmente
configurado e não alteram o sistema operacional, os serviços ou os contêineres.

```bash
export OUT_ROOT="$PWD/evidence/runs/readiness-polling"
export IMAGE_TAG=sas-agent:evaluation
./scripts/evaluate.sh host_audit
./scripts/evaluate.sh host_ready
WAIT_FOR_STABILITY=1 ./scripts/evaluate.sh host_ready
```

`host_audit` registra o diagnóstico e compara o ambiente separadamente com as
campanhas históricas `historical_baseline_20261112` e `historical_baseline_20261113`, lidas dos diretórios originais por meio de `scripts/lib/historical_evidence.py`. `host_ready` retorna erro
se algum critério obrigatório de admissão falhar. Ambos podem ser executados
antes ou depois de `freeze`; um protocolo existente em
`$OUT_ROOT/meta/protocol_frozen.json` é verificado automaticamente.
Use `host_ready --require-frozen` para exigir esse protocolo.
Para a admissão definitiva, use
`host_ready --target integrated_band_profile --require-target-plan`,
substituindo o estágio pelo experimento desejado. Essa opção exige o protocolo
geral, o plano individual e os arquivos necessários à execução desse estágio.
Antes disso, a ausência de certificados é registrada como pendência.

A admissão requer um daemon Docker no computador monitorado, rootful ou rootless.
A presença dos certificados não substitui a verificação da conexão mTLS.

A porta padrão verificada é a 19717 do experimento de sensibilidade do polling de readiness. Use `--target` para selecionar
outro experimento ou `--port` para indicar portas específicas.
A espera verifica a cada 5 segundos, por até 900 segundos, temperatura,
carga, CPU e atividade de swap; `--timeout` e `--interval` ajustam essa espera.
O tempo de coleta conta no prazo. Uma leitura concluída após o prazo é registrada
e não aprova a espera. Após a espera, o inventário é coletado novamente.

Cada auditoria cria um subdiretório novo em `$OUT_ROOT/00_host_audit/`,
preservando os anteriores. As recomendações são manuais. O fluxo histórico
`preflight` → `freeze` permanece independente.

## Sensibilidade do polling de readiness

Estágio opcional, fora de `all`. Em uma árvore limpa, use uma imagem local, a
porta 19717 livre e um `OUT_ROOT` novo. Mantenha os certificados fora da saída.

```bash
export OUT_ROOT="$PWD/evidence/runs/readiness-polling"
export CERTS_DIR=/path/to/harness/certs IMAGE_TAG=sas-agent:evaluation
./scripts/evaluate.sh preflight
./scripts/evaluate.sh freeze
PREPARE_ONLY=1 ./scripts/evaluate.sh readiness_polling_sensitivity
# Após conferir o plano, ou para retomar uma coleta interrompida:
RESUME=1 ./scripts/evaluate.sh readiness_polling_sensitivity
.venv/bin/python analysis/readiness_polling_sensitivity.py \
  --campaign "$OUT_ROOT/17_readiness_polling_sensitivity" \
  --out-dir "$OUT_ROOT/17_readiness_polling_sensitivity_analysis"
```

São 20 pares por perfil (CBRS e ANATEL), com ordem balanceada e semente
304242. A espera de 10 ou 50 ms começa **após** uma sonda malsucedida.
Cada implantação usa um contêiner e SQLite novos, sem aquecimento nem limpeza
de caches do host. O tempo funcional inclui a autorização administrativa e
termina no recebimento da única Registration se a resposta for válida.

Conserve `meta/protocol_frozen.json` junto à campanha. A análise exige as
mesmas versões dos scripts de coleta e perfis. `runs.csv` e `probes.csv`
preservam todas as tentativas; `retained` distingue as observações científicas.
Somente falhas anteriores à medição, sem retorno do Docker nem sondas, admitem
nova tentativa explícita. Se uma interrupção abrupta deixar uma tentativa
sem desfecho ou artefatos divergentes, preserve a pasta para revisão manual.
Use uma saída de análise nova a cada execução.

## Validação independente de provisionamento

Estágio opcional, excluído de `all`: cenário A, 1500 dispositivos, K=1, 3 e 5,
em 20 blocos aleatorizados (60 implantações). Mantém o K=3 selecionado na
calibração original e os limites dessa calibração.

```bash
export OUT_ROOT="$PWD/evidence/runs/provisioning-validation"
export CERTS_DIR=/path/to/harness/certs
export IMAGE_TAG=sas-agent:evaluation

./scripts/evaluate.sh preflight
./scripts/evaluate.sh freeze
PREPARE_ONLY=1 ./scripts/evaluate.sh provisioning_validation
./scripts/evaluate.sh provisioning_validation
# Após interrupção ou falha de infraestrutura:
RESUME=1 ./scripts/evaluate.sh provisioning_validation
# Após corrigir a infraestrutura, se uma imagem divergente interrompeu a campanha:
RESUME=1 RECOVER_IMAGE_MISMATCH="infraestrutura corrigida" \
  ./scripts/evaluate.sh provisioning_validation

.venv/bin/python analysis/provisioning_validation.py \
  --campaign "$OUT_ROOT/15_provisioning_validation" \
  --out-dir "$OUT_ROOT/15_provisioning_validation_analysis"
```

`PROVISIONING_VALIDATION_SEED` permite definir a semente antes de congelar o
plano. O padrão é 204242, pois as sementes derivadas de 104242 coincidem com
sementes históricas dos experimentos colocados. A nova modalidade usa
identidades de dispositivos independentes de K; a distribuição do espectro
entre instâncias continua dependendo de K.

A persistência efetiva é consultada após as medições. Violações de limites,
falhas do SAS Agent e medições ausentes são preservadas e não são repetidas.
A calibração histórica não registrou os PRAGMAs efetivos do SQLite; a análise
identifica essa persistência como declarada e não verificada.

## Cenário integrado de gerenciamento por BandProfile

Estágio opcional, excluído de `all`. Executa três instâncias reais do SAS Agent
com a mesma imagem Docker, mTLS e estado SQLite independente. Compara a
substituição seletiva de C com o reprovisionamento conjunto das três instâncias.
Os perfis sintéticos de C e C' ficam em `benchmarks/integrated_profiles/`.

```bash
export OUT_ROOT="$PWD/evidence/runs/integrated-band-profile"
export CERTS_DIR=/path/to/harness/certs
export IMAGE_TAG=sas-agent:evaluation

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
