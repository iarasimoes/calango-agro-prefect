# Calango Agro — Atividade 03 · Prefect

Projeto acadêmico de monitoramento climático para seguros paramétricos. O objetivo é coletar dados por município, validar temperaturas em duas fontes, calcular as decisões por apólice e preservar evidências de auditoria. Não executa pagamentos reais.

## 1. Arquitetura

```mermaid
flowchart TD
    A[carteira.csv] --> B[Deployment coleta-climatica/diaria]
    S[Secret Block] --> C[Tasks paralelas por município]
    B --> C
    C --> O[Open-Meteo]
    C --> W[OpenWeatherMap]
    O --> D[Validar temperaturas e chuva]
    W --> D
    D --> E[Persistir coleta e carteira por data e UUID]
    E --> F{Falhas acima de 20%?}
    F -- Sim --> G[Failed: sem disparo]
    F -- Não --> H[Completed]
    H --> I[Prefect Automation: evento Completed da coleta]
    I --> J[Deployment indenizacao-climatica/apos-coleta]
    E --> J
    J --> K[decisoes.json: indenizações, alertas, revisão e sem ação]
```

O servidor Prefect 3.7.6 utiliza PostgreSQL para seus metadados e serviços de agendamento/eventos. Dois workers de tipo Process, cada um em seu container Docker, consultam o mesmo work pool `calango-pool`. O código é incorporado à imagem, não montado da máquina host. O worker usa processos locais ao próprio container para executar os flows. O volume compartilhado `./data:/audit` guarda os resultados, independentemente de qual worker execute cada flow. O evento de conclusão transmite somente o identificador da coleta, usado para localizar os dados exatos, inclusive se houver duas execuções no mesmo dia. O arquivo `coleta.json` contém a carteira da execução, os dados agregados, status e temperaturas; `decisoes.json` contém todas as decisões e totais.

Esta arquitetura distribui o trabalho entre containers em um host. Em produção multi-host, trocar o bind mount por armazenamento compartilhado de rede ou objeto, e hospedar servidor e banco em infraestrutura disponível continuamente. O ambiente acadêmico não recupera automaticamente dias perdidos em caso de desligamento; a API atual fornece temperatura do momento, e um backfill histórico exigiria outra estratégia.

## 2. Pré-requisitos

- Docker Desktop em modo Linux containers (ou Docker Engine + Compose v2).
- Porta 14200 livre no host. O servidor publica apenas em `127.0.0.1:14200`; a porta interna continua 4200. Se alterar a porta, ajuste também `PREFECT_SERVER_UI_API_URL` e o túnel SSH. O endereço interno dos workers permanece `http://server:4200/api`.
- Python 3.12 na imagem. Prefect 3.7.6, FastAPI 0.138.0 e Starlette 1.3.1 estão fixados em `requirements.txt`, conforme combinação validada na VPS. A fixação corrige a incompatibilidade de inicialização envolvendo `Body(..., min_items=1)`.
- Conta e chave ativa em https://home.openweathermap.org/api_keys (API Current Weather Data).
- **O `carteira.csv` incluído é o arquivo oficial fornecido para a atividade**, com 40 apólices em 20 municípios de Minas Gerais. O leitor aceita CSV UTF-8 com separador vírgula ou ponto e vírgula, cabeçalhos com acentos e alguns aliases. Confira os nomes reais das colunas. Campos esperados: `municipio`, `latitude`, `longitude`, `cultura`, `limite_chuva_mm`, `valor_segurado`, `fator`; `id_apolice` é opcional (se ausente, usa a linha). Valores monetários sem separadores de milhar; fator decimal (ex.: 0.5). Coordenadas divergentes para o mesmo município são rejeitadas para evitar escolher uma arbitrariamente.

## 3. Execução

Abra um terminal na raiz do projeto, na VPS Linux (ambiente utilizado na validação) ou em uma máquina local com Docker Compose v2. Na VPS, o diretório utilizado foi `/opt/labs-puc/calango-agro`.

```bash
docker compose up -d --build
docker compose ps
docker compose exec worker-1 python scripts/secret.py
docker compose exec worker-1 python scripts/deploy.py
```

Os últimos dois comandos solicitam a chave de modo oculto e registram os deployments e a Automation. Alternativamente, execute `powershell -ExecutionPolicy Bypass -File scripts/deploy.ps1` ou, em Linux/macOS, `bash scripts/deploy.sh`. Não passe a chave na linha de comando, não publique a chave e não habilite logs HTTP de depuração. O password do PostgreSQL em compose é apenas credencial local de laboratório; não exponha o ambiente à internet.

Em execução local, abra http://localhost:14200. Para acessar a VPS, mantenha um túnel SSH aberto no computador cliente (substitua o usuário e host):

```bash
ssh -N -L 14200:127.0.0.1:14200 usuario@IP_DA_VPS
```

Abra http://localhost:14200 no navegador do cliente. O túnel evita expor a interface administrativa à internet. Para validar o servidor no host: `curl http://127.0.0.1:14200/api/health`. Se necessário, consulte `docker compose logs --tail=100 server` e `docker compose ps`.

Confira o work pool e os dois workers Online. Em Deployments, verifique que a coleta tem cron `0 6 * * *`, timezone `America/Sao_Paulo`, e que a indenização não tem agendamento. Em Automations, verifique a regra `coleta-concluida-dispara-indenizacao`. Ela escuta o evento `prefect.flow-run.Completed`, limitado ao ID do deployment de coleta, e executa o deployment de indenização passando `{{ event.resource.id }}`.

### Execução manual da coleta

```bash
docker compose exec worker-1 prefect deployment run coleta-climatica/diaria
```

Acompanhe a run na UI. Depois de concluída, uma run de indenização deve aparecer automaticamente. **Não execute a indenização manualmente para demonstrar a Automation.** Confira logs, contagens e arquivos em `data/AAAA-MM-DD/<UUID>/`. A pasta `data/index` associa cada UUID à data. Reexecutar a indenização da mesma coleta substitui atomicamente seu resultado, sem duplicar pagamentos (nenhum pagamento é realizado). Novas coletas preservam versões de auditoria.

### Testes de regras

```bash
docker compose exec worker-1 python -m unittest discover -s tests -v
```

Testes: janela exata D-30 até D-1 e D até D+6, diferença de 3°C, falhas de 20%, limites de alertas, precedência da revisão manual, cálculo e deduplicação. Esses testes não substituem o teste de integração das APIs e da Automation.

### Teste negativo real

1. Anote o ID/horário da coleta bem-sucedida.
2. Execute `docker compose exec worker-1 python scripts/secret.py` e informe um valor fictício inválido (nunca sua chave em um print).
3. Dispare novamente `docker compose exec worker-1 prefect deployment run coleta-climatica/diaria`.
4. Aguarde retries e estado Failed. Confirme que não surgiu uma indenização associada ao UUID dessa coleta. Confira `coleta.json` com `aprovado: false` e sem `decisoes.json`.
5. Restaure a chave válida pelo mesmo script e confirme a automação com nova coleta. Evite realizar o teste negativo próximo do agendamento diário.

Se a chuva real não produzir indenizações ou alertas no dia, mostre os totais reais e complemente com testes controlados; não altere os dados oficiais nem apresente resultados simulados como reais. Para visualizar logs dos serviços: `docker compose logs --tail 80 server worker-1 worker-2`. Para desligar: `docker compose down` (não use `-v` se quiser manter os metadados).

## 4. Decisões técnicas e situação-problema

| Problema | Decisão e justificativa |
|---|---|
| Consultas lentas | `ThreadPoolTaskRunner(max_workers=8)` e `.submit()` nativo do Prefect; deduplicação por município. Limita concorrência e evita consultas repetidas por apólice, exceto retries. |
| Um erro interrompe tudo | Timeout HTTP, duas novas tentativas (5 e 15 s), captura de falhas individuais. Exatamente 20% é tolerado; acima de 20% reprova toda a coleta. |
| Dados perdidos | Agendamento no servidor às 06h de São Paulo, containers com reinício automático para servidor/worker quando aplicável, banco e dados persistentes. O host deve permanecer ligado. |
| Pagamento indevido | Compara temperaturas atuais das duas fontes; diferença superior a 3°C ou falha implica conferência manual. Valores ausentes/inválidos não viram zero. A validação de temperatura é a regra exigida; não valida chuva com uma segunda fonte. |
| Sem prova | Persistência por data e UUID, snapshot da carteira, valores usados, status e decisões de todas as apólices. Escritas atômicas em JSON. |
| Chave exposta | Secret Block carregado dentro da task, não é parâmetro. Erros HTTP registram fonte e status sem URL, e exceções de transporte são substituídas por mensagens sem credenciais. |

## 5. Regras de negócio

- Coleta: soma precipitação dos 30 dias anteriores, previsão de hoje até D+6, temperatura das duas fontes; uma captura por município (salvo retries).
- Suspeito: diferença absoluta de temperatura > 3°C.
- Município com falha: retries esgotados; coleta reprovada se falhas/total > 0,20. Suspeitos não contam como falhas de captura.
- Indenização: chuva acumulada < limite, valor segurado × fator.
- Alerta: limite ≤ chuva acumulada ≤ 1,2 × limite, e previsão < 5 mm.
- Conferência manual: suspeito ou falha; precede qualquer outra regra. Demais apólices: sem ação.
- As execuções são desacopladas: nenhum flow chama o outro; somente a Automation do Prefect registra a execução downstream após sucesso.

## 6. Evidências e entrega

O relatório `evidencias.pdf` acompanha o projeto na raiz do repositório, com capturas reais da VPS e os resultados dos testes. `EVIDENCIAS.md` registra o roteiro de reprodução das evidências.

### Resultados da validação (13/12/2026)

| Indicador | Resultado observado |
|---|---:|
| Municípios / apólices | 20 / 40 |
| Coleta normal / indenização | Completed / Completed |
| Duração exibida dos flows | 4 s / 1 s |
| Municípios com falha / suspeitos na coleta normal | 0 / 0 |
| Indenizações calculadas | 12 |
| Alertas / conferência manual | 0 / 0 |
| Apólices sem ação | 28 |
| Valor total calculado (sem pagamento real) | R$ 325.050,00 |
| Testes unitários | 7 aprovados |
| Coletas com chave inválida | 2 Failed, sem nova indenização no histórico observado |

A coleta normal rodou no `worker-1` e a indenização automática no `worker-2`. Os valores dependem da data e das condições climáticas; não são resultados esperados fixos para novas execuções. O ambiente é um laboratório, com persistência compartilhada no mesmo host, não uma implantação multi-host de produção.

### Publicação

 Publique código, Dockerfile, Compose, scripts, carteira oficial e README no Git. Envie o link do repositório no Canvas até 15/12/2026. Se usar repositório privado, assegure que o professor tenha acesso. Não inclua chave, dados de execução sensíveis ou credenciais no Git.

## 7. Referências

- Enunciado: Atividade 03 – Prefect, Orquestração de Workflows.
- Prefect 3: https://docs.prefect.io/v3/how-to-guides/automations/creating-deployment-triggers
- Prefect YAML: https://docs.prefect.io/v3/how-to-guides/deployments/prefect-yaml
- Open-Meteo: https://open-meteo.com/en/docs
- OpenWeatherMap: https://openweathermap.org/current
