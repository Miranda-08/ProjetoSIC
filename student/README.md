# Plataforma de Telemetria em Tempo Real — Nazaré (SIC 2026/27)

Plataforma auto-contida de processamento de *streams* e telemetria para um *heat* de surf de ondas grandes: Kafka 4.0 (modo KRaft), motor de *stream processing* em Python, Telegraf 1.40, InfluxDB 3 Core 3.12, Grafana 12.4.3, InfluxDB 3 Explorer 1.11.0 e recetor HTTP de alertas (webhook).

## Pré-requisitos

- **Docker** com Compose v2 (Docker Desktop no Windows/WSL2 ou macOS; Docker Engine + plugin Compose no Linux), com pelo menos **6–8 GB de RAM** atribuídos.
- **Portas livres** em `127.0.0.1`: `9094` (Kafka), `8181` (InfluxDB 3), `8888` (Explorer) e `3000` (Grafana).
- **Acesso à internet** no primeiro arranque, para o job `alarms-init` instalar os pacotes Python (PyPI) e descarregar os plugins oficiais do InfluxDB 3 (GitHub). O resto da plataforma arranca sem acesso externo.
- **Finais de linha (Windows):** manter finais de linha Linux (**LF**) em `scripts/setup/setup.sh`, respeitando o `.gitattributes`. Um script com CRLF falha dentro do contentor.

## Arranque limpo (a partir de um clone/arquivo limpo)

O único passo prévio ao `docker compose up` é a geração local do *admin token*, que nunca é incluído no repositório nem no arquivo de entrega.

### 1. Gerar o *admin token*

**Windows (PowerShell):**

```powershell
docker compose down -v
docker run --rm -v "${PWD}:/work" -w /work python:3.12-slim python scripts/make_token.py
```

**macOS / Linux / WSL2 (bash/zsh):**

```bash
docker compose down -v
docker run --rm -v "$PWD:/work" -w /work python:3.12-slim python scripts/make_token.py
```

Notas:

- No Git Bash do Windows, prefixar o comando `docker run` com `MSYS_NO_PATHCONV=1`.
- Para regenerar o token quando já existem ficheiros antigos (por exemplo, após um `docker compose down -v`), acrescentar `--force` ao comando.

### 2. Subir toda a plataforma num único comando

Igual nas três plataformas:

```bash
docker compose up -d --build
docker compose ps -a
```

Aguardar até que os três jobs *one-shot* (`kafka-init`, `influxdb3-init`, `alarms-init`) apresentem o estado `Exited (0)` (1–3 minutos na primeira execução) e os restantes serviços estejam `Up`/`healthy`. Não é necessário nenhum passo manual em interfaces gráficas nem na linha de comandos.

## Verificação e utilização

- **Dashboard Grafana:** `http://localhost:3000`, dashboard *"Nazare heat - live"*. Para editar: utilizador `admin`, palavra-passe `nazare-lab` (ou o valor de `GRAFANA_ADMIN_PASSWORD`).
- **InfluxDB 3 Explorer (queries SQL ad-hoc):** `http://localhost:8888`. Colar o token de `token.env` e usar a base de dados `nazare`.

### Teste de isolamento de rede (zona `field`)

```bash
docker compose --profile tools run --rm probe
```

Todas as linhas do relatório devem indicar `as_designed: true`.

### Executar um *heat* e validar os resultados

Cada execução de `verify` pressupõe exatamente um *heat* na plataforma. Para testar outra seed, repetir desde `docker compose down -v`.

```bash
docker compose --profile run run --rm simulator --seed 2026 --heat-minutes 10 --speedup 4
```

Aguardar ~20–30 s após o fim do simulador (fecho das últimas janelas e escrita final) e depois:

```bash
docker compose --profile tools run --rm verify --seed 2026 --heat-minutes 10
```

### Consultar os alertas recebidos no webhook

```bash
docker compose logs webhook
```

### Testes unitários do motor (sem Docker)

**Windows (PowerShell):**

```powershell
cd scoring_engine
py -m unittest discover -s tests -v
py tests/check_other_seeds.py
```

**macOS / Linux:**

```bash
cd scoring_engine
python3 -m unittest discover -s tests -v
python3 tests/check_other_seeds.py
```

**Sem Python local** (a partir da pasta que contém o `compose.yaml`; em macOS/Linux usar `"$PWD:/work"`):

```powershell
docker run --rm -v "${PWD}:/work" -w /work/scoring_engine python:3.11-slim python -m unittest discover -s tests -v
```

## Parar e limpar

```bash
docker compose down        # pára os contentores e mantém os volumes
docker compose down -v     # pára os contentores e apaga todos os volumes (incluindo o token já adotado pelo servidor)
```

Depois de um `docker compose down -v`, voltar a gerar o token (passo 1) antes do próximo `docker compose up`.
