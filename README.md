# Monitor de rotas BGP com Prefect

Pipeline que confere, a cada 15 minutos, como a internet está vendo os prefixos de uma rede. Ele usa os dados
públicos dos coletores BGP do RIPE e registra dois tipos de problema: **perda de visibilidade** (o prefixo deixou
de ser visto) e **rota suspeita** (outro AS anunciando o bloco, ou a origem certa aparecendo atrás de um AS
desconhecido). Todo dia às 07:00 gera um resumo com a disponibilidade de cada prefixo.

Trabalho final da disciplina Orquestração de Workflows, da pós-graduação em Engenharia de IA e MLOps da PUC Minas.

**Vídeo de apresentação:** LINK_DO_VIDEO (YouTube, não listado: abre direto pelo link, sem login).

## O problema

O monitoramento de um NOC (Zabbix, PRTG, SNMP) mostra a rede por dentro: sessão BGP com o upstream estabelecida,
interfaces UP, tráfego normal. Mas um prefixo pode sumir da internet com tudo verde por dentro. Alguns exemplos:
um filtro novo no upstream, uma prefix-list alterada numa janela de manutenção, o prefixo de um cliente que
deixou de ser repassado. Pode acontecer também o contrário: outro AS começa a anunciar o seu bloco (sequestro de
prefixo) e atrai o tráfego que era seu.

Nada disso gera alarme interno, porque dentro da rede nada caiu. Normalmente quem avisa é o cliente, ou alguém
que resolve abrir um Looking Glass e conferir na mão.

Este pipeline faz essa conferência sozinho. A cada 15 minutos ele pergunta aos coletores do RIPE RIS (roteadores
espalhados pelo mundo, com sessões BGP com centenas de operadoras) como eles estão vendo cada prefixo, guarda o
histórico e abre um evento quando aparece um problema. Quando o problema some, o evento é resolvido com a duração.

## O que é verificado

A rede de exemplo é o bloco `177.67.80.0/22` do AS53013, que aparece na internet como /22, dois /23 e quatro /24
(dados públicos). Como a internet normalmente não aceita anúncio IPv4 menor que /24, consultar esses 7 prefixos
cobre todas as formas de alguém anunciar um pedaço do bloco, inclusive o sequestro por prefixo mais específico.

Para cada prefixo, o arquivo [config/prefixos.yaml](config/prefixos.yaml) define:

| Regra | Evento quando falha |
|---|---|
| Mínimo de peers do RIS que precisam ver o prefixo | `PERDA_VISIBILIDADE` |
| Origens permitidas (último AS do AS-path) | `ROTA_SUSPEITA` |
| Vizinhos permitidos de cada origem (o AS logo antes dela no AS-path) | `ROTA_SUSPEITA` |

A verificação do vizinho pega a origem forjada: quem quer sequestrar um prefixo sem chamar atenção monta um
AS-path terminando no AS verdadeiro (`... 64500 53013`). A origem parece certa, mas o AS antes dela não é nenhum
dos vizinhos conhecidos.

Cada evento tem status `ABERTO` ou `RESOLVIDO`, início, fim e duração. Só a mudança de estado vira evento: um
prefixo fora do ar por 40 minutos gera um evento, e não um alerta a cada leitura.

## Arquitetura

```mermaid
flowchart LR
    subgraph compose[docker compose]
        PG[(postgres<br/>bancos prefect e monitor_bgp)]
        SRV[prefect-server<br/>API, interface e agendamento]
        DEP[deploy<br/>roda uma vez]
        WRK[worker<br/>executa os flows]
    end
    RIS[(RIPEstat<br/>Looking Glass do RIS)]
    DEP -->|registra deployments e Variables| SRV
    SRV -->|runs agendadas| WRK
    WRK -->|consulta os 7 prefixos| RIS
    WRK -->|leituras, eventos e resumo| PG
    SRV --- PG
```

| Serviço | Papel |
|---|---|
| `postgres` | Um Postgres com dois bancos: `prefect` (do Prefect server) e `monitor_bgp` (do pipeline, criado por [sql/init.sql](sql/init.sql)) |
| `prefect-server` | API, interface em http://localhost:4200 e agendamento das runs |
| `deploy` | Sobe, cria o work pool `monitor-bgp`, roda o [deploy.py](deploy.py) e termina (Exited 0 é o esperado) |
| `worker` | Fica consultando o work pool e executa as runs. O código dos flows está dentro da imagem ([Dockerfile](Dockerfile)) |

Os dois flows:

**`verificar-prefixos`**, a cada 15 minutos ([flows/verificar.py](flows/verificar.py)):

```
consultar (1 task por prefixo, em paralelo com .map, com retry)
  -> avaliar (visibilidade, origem e vizinho)
  -> gravar (leitura da janela e abertura/resolução de eventos, numa transação)
```

**`resumo-diario`**, às 07:00 ([flows/resumo.py](flows/resumo.py)): calcula, para o dia anterior, a porcentagem de
leituras em que cada prefixo estava visível, quantas leituras tiveram rota suspeita e quantos eventos abriram.

Tabelas do banco `monitor_bgp`:

| Tabela | Conteúdo | Chave |
|---|---|---|
| `leituras` | Uma linha por prefixo a cada 15 minutos: peers, origens, visível, rota suspeita e motivo | (janela, prefixo) |
| `eventos` | Só as mudanças de estado, com início, fim e duração | (prefixo, tipo, início), e no máximo um aberto por prefixo e tipo |
| `resumo_diario` | Disponibilidade e contagens de cada prefixo por dia | (data, prefixo) |

## Ferramentas

| Ferramenta | Por que |
|---|---|
| **Prefect 3.7.6** | O pipeline é feito de execuções curtas e frequentes (96 por dia), com a mesma consulta repetida para cada prefixo. No Prefect isso é um flow Python com `.map`, `retries` na task e agendamento definido no próprio `deploy.py`. |
| **PostgreSQL 16** | Guarda o histórico e permite resolver a idempotência no próprio banco (chave primária, `ON CONFLICT` e índice único parcial). |
| **API RIPEstat (Looking Glass)** | Dados do RIPE RIS quase em tempo real, públicos e sem chave. O professor consegue rodar sem cadastrar nada. |
| **Docker Compose** | Sobe tudo com um comando, já com os deployments registrados. |

Por que não Airflow: funcionaria, mas o pipeline é pequeno e o Airflow pediria mais serviços (scheduler, webserver
e init) para o mesmo resultado. Por que não MLflow: não há modelo para treinar nem versionar. Por que não usei uma
Automation do Prefect: o alerta faz parte da própria verificação; não existe outro processo que precise ser disparado.

## Como executar

Precisa de Docker com Docker Compose e acesso à internet (para a API do RIPEstat). No Windows, clone fora de pastas
sincronizadas (Google Drive, OneDrive), por causa do arquivo `sql/init.sql` que o Postgres monta.

1. Clonar o repositório:

   ```bash
   git clone https://github.com/mpauloprado/monitor-bgp-prefect.git
   cd monitor-bgp-prefect
   ```

2. Subir:

   ```bash
   docker compose up -d
   ```

   Na primeira vez a imagem do worker é montada e o comando leva um ou dois minutos. No fim, `docker compose ps -a`
   mostra `postgres`, `prefect-server` e `worker` rodando e `deploy` como `Exited (0)`. Não precisa de `.env`: sem
   ele, o compose usa o usuário e a senha do [.env.example](.env.example).

3. Abrir http://localhost:4200. Em **Deployments** aparecem `verificar-prefixos/a-cada-15-min` e
   `resumo-diario/diario`; em **Work Pools > monitor-bgp**, o worker aparece como Online. As runs agendadas
   ficam em **Runs** (Scheduled).

4. Para não esperar a próxima janela de 15 minutos: **Deployments > verificar-prefixos > a-cada-15-min > Run >
   Quick run**. Ou pelo terminal:

   ```bash
   docker compose exec worker prefect deployment run verificar-prefixos/a-cada-15-min
   ```

   No log da run aparece uma linha por prefixo, com o número de peers, as origens vistas e `ok` ou o motivo do problema.

Para mudar a rede monitorada, edite `config/prefixos.yaml` e rode `docker compose up -d --build` (o arquivo vai
dentro da imagem).

Para desligar: `docker compose down` (mantém o histórico) ou `docker compose down -v` (apaga também o banco).

## Testar incidentes, retry e idempotência

Um prefixo real dificilmente vai cair durante um teste, por isso há duas Variables do Prefect (criadas pelo
`deploy.py`) para simular problemas. Elas são editadas em **Variables**, na interface. Leituras e eventos simulados
ficam marcados com `simulado = true` no banco.

**Incidente.** Em `simular_incidente`, coloque o prefixo e o tipo de simulação:

```json
{"prefixo": "177.67.81.0/24", "tipo": "vizinho"}
```

| Tipo | O que acontece | Evento |
|---|---|---|
| `perda_visibilidade` | Só 1 peer continua vendo o prefixo | `PERDA_VISIBILIDADE` |
| `origem` | 3 peers passam a ver o AS64500 anunciando o prefixo | `ROTA_SUSPEITA` |
| `vizinho` | 3 peers veem a origem certa atrás do AS64500 (origem forjada) | `ROTA_SUSPEITA` |

O AS64500 é da faixa reservada para documentação. Rode um Quick run: o log mostra `ABERTO ROTA_SUSPEITA ...`.
Depois volte a Variable para `{"prefixo": "", "tipo": ""}`. Na run da janela seguinte, o log mostra
`RESOLVIDO ... depois de 0:15:00`.

**Retry.** Mude `simular_falha_api` para `true` e rode um Quick run. As duas primeiras tentativas de cada consulta
falham, e a interface mostra as tasks em Retrying. A terceira dá certo e a run termina em Completed. Volte para `false`.

Se a API falhar de verdade em todas as tentativas, o prefixo fica sem leitura e a run termina em Failed, mas
nenhum evento é aberto: falha da API não é problema na rede.

**Idempotência.** Rode dois Quick runs seguidos, na mesma janela de 15 minutos. A consulta abaixo continua
mostrando 7 leituras para a janela, e nenhum evento é aberto de novo:

```bash
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT janela, count(*) FROM leituras GROUP BY 1 ORDER BY 1 DESC LIMIT 3"
```

**Resumo diário.** Para gerar o resumo de um dia sem esperar as 07:00:

```bash
docker compose exec worker prefect deployment run resumo-diario/diario --param data=2026-12-18
```

## Consultar o banco

Os comandos abaixo imprimem o resultado e voltam para o terminal:

```bash
# eventos, do mais recente para o mais antigo
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT prefixo, tipo, status, inicio, duracao, motivo, simulado FROM eventos ORDER BY inicio DESC"

# última leitura de cada prefixo
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT DISTINCT ON (prefixo) prefixo, janela, peers, origens, visivel, rota_suspeita FROM leituras ORDER BY prefixo, janela DESC"

# resumo por dia
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT * FROM resumo_diario ORDER BY data DESC, prefixo"
```

Sem o `-c "..."`, o `psql` abre em modo interativo; para sair, digite `\q`.

## Decisões técnicas

**Looking Glass, um prefixo por consulta.** O Looking Glass do RIPEstat responde com menos de um minuto de atraso,
mas só pelo prefixo exato. Consultar o /22 não traz os /23 e /24. Outra consulta da API lista os mais específicos, mas com
horas de atraso. Por isso o pipeline consulta os 7 prefixos que formam o /22.

**15 minutos.** São 7 consultas por janela, 672 por dia. O RIPEstat não tem limite de consultas, mas pede cadastro para
quem passa de 1.000 por dia com frequência, e aceita até 8 consultas simultâneas por IP (aqui são 7). Com o
identificador `sourceapp` cadastrado no RIPE, dá para reduzir o intervalo para 5 minutos.

**Idempotência pela janela.** A janela de cada run vem do horário em que ela foi agendada, e não do relógio. Uma run
agendada para 10:15 grava na janela 10:15, mesmo que execute atrasada ou seja tentada de novo. A leitura é gravada com
`ON CONFLICT (janela, prefixo) DO UPDATE`, e o evento com chave única, mais um índice que impede dois eventos abertos
para o mesmo prefixo e tipo. Rodar de novo não duplica nada.

**Só mudança de estado vira evento.** Assim não há uma enxurrada de alertas repetidos, e o evento resolvido já traz a
duração do problema, que é o que o NOC precisa para o histórico e o SLA.

**Falha da API não é alerta.** A consulta tem 3 novas tentativas, com 20 segundos entre elas. Se ainda assim falhar, a
leitura não é gravada e a run termina em Failed, visível na interface. Gravar zero peers geraria um falso alerta de
perda de visibilidade.

**Mínimo de peers por prefixo.** O /22 e os /23 são vistos por cerca de 330 peers do RIS, e os /24 por cerca de 10.
Um mínimo único geraria alarme falso nos /24.

**Lista de origens, e não uma origem só.** Os /24 do exemplo aparecem com duas origens, o AS53013 e o AS268581.
Origem diferente nem sempre é ataque: pode ser um cliente com AS próprio ou um serviço de mitigação de DDoS
anunciando o prefixo durante um ataque. As origens legítimas ficam na configuração.

**Vizinho da origem.** Pega a origem forjada sem consulta extra, porque o AS-path já vem na resposta. A lista de
vizinhos foi montada a partir dos caminhos reais (o AS52468 aparece em quase todos). Um vizinho novo e legítimo gera
alerta até alguém atualizar a lista, o que também é útil para o NOC. Quem forjar dois saltos do caminho passa por esta
verificação; a proteção completa depende de RPKI e de validação de caminho nos próprios roteadores.

**Sem guardar a resposta bruta.** A resposta da API para o /22 chega a cerca de 170 KB (traz as communities de cada
peer). Guardando todas, seriam uns 50 MB por dia. A tabela `leituras` guarda só o que as regras usam.

**Um compose só, com deploy automático.** O serviço `deploy` registra os deployments e as Variables a cada `up`, e o
worker só sobe depois que ele termina com sucesso. Não existe passo manual de deploy.

## Estrutura

```
config/prefixos.yaml   rede monitorada: prefixos, mínimos de peers, origens e vizinhos permitidos
flows/ripestat.py      consulta ao Looking Glass
flows/regras.py        regras de visibilidade, origem e vizinho, e a simulação de incidentes
flows/banco.py         gravações no Postgres (leituras, eventos e resumo)
flows/verificar.py     flow verificar-prefixos (a cada 15 minutos)
flows/resumo.py        flow resumo-diario (07:00)
deploy.py              registra os deployments e cria as Variables
sql/init.sql           cria o banco monitor_bgp e as tabelas
Dockerfile             imagem do worker e do deploy
docker-compose.yml     postgres, prefect-server, deploy e worker
```

## Problemas comuns

- **Porta 4200 em uso:** outro Prefect rodando na máquina. Pare o outro antes de subir.
- **`prefect-server` não sobe com erro de autenticação no log:** o volume do Postgres foi criado antes com outra senha
  (o Postgres guarda a senha da primeira subida). `docker compose down -v` e `docker compose up -d`.
- **Mudou o código ou a configuração:** `docker compose up -d --build`.

## Próximos passos

- Enviar os eventos por e-mail ou Telegram.
- Monitorar prefixos IPv6.
- Painel com o histórico de disponibilidade.
