# Monitor de rotas BGP com Prefect

Pipeline que confere, em intervalos curtos, como a internet está vendo os prefixos de uma rede. Ele usa os dados
públicos dos coletores BGP do RIPE e avisa dois tipos de problema: **perda de visibilidade** (o prefixo deixou de
ser visto) e **rota suspeita** (outro AS anunciando o bloco, ou a origem certa aparecendo atrás de um AS
desconhecido). O alerta já sai com a causa: qual prefixo, quantas redes estão vendo, qual origem e qual vizinho.

Trabalho final da disciplina Orquestração de Workflows, da pós-graduação em Engenharia de IA e MLOps da PUC Minas.

**Vídeo de apresentação:** LINK_DO_VIDEO (YouTube, não listado: abre direto pelo link, sem login).

## Contexto: o que é BGP

A internet é formada por milhares de redes independentes: operadoras, provedores, empresas, universidades. Cada uma
é um **AS** (*Autonomous System*, sistema autônomo), identificado por um número, o ASN. Essas redes trocam rotas
pelo **BGP** (*Border Gateway Protocol*): cada AS anuncia para os vizinhos quais blocos de IP ele atende (os
**prefixos**, como `131.108.184.0/22`), e o anúncio vai sendo repassado de rede em rede. É assim que o resto da
internet aprende o caminho até um endereço.

Cada rota carrega o **AS-path**, a lista de ASes por onde o anúncio passou. Em `3356 37468 22381`, o último AS
(`22381`) é a **origem**, quem anunciou o prefixo. O penúltimo (`37468`) é o **vizinho da origem**, normalmente uma
operadora que vende trânsito para ela. Uma rede com vários links de operadoras diferentes aparece atrás de vários
vizinhos, mas a origem é sempre a mesma.

Um **Looking Glass** é um serviço que mostra como roteadores de outras redes estão vendo um prefixo, ou seja, é
olhar a sua rede de fora.

## O problema

O monitoramento de um **NOC** (*Network Operations Center*) mostra a rede por dentro: sessão BGP com a operadora
estabelecida, interfaces no ar, nenhum alarme. Mas um prefixo pode sumir da internet com tudo verde por dentro: um
filtro novo na operadora de trânsito, uma prefix-list alterada numa janela de manutenção, o prefixo de um cliente que
deixou de ser repassado.

Também tem o lado de segurança. O BGP aceita, por padrão, o que os vizinhos anunciam, e isso abre espaço para:

- **Prefix hijack** (sequestro de prefixo): outro AS anuncia o seu bloco e atrai parte do tráfego que era seu.
- **Sub-prefix hijack** (sequestro por prefixo mais específico): o atacante anuncia um /24 que fica dentro do seu
  /22. Como o roteador sempre prefere a rota mais específica, ele leva o tráfego daquele /24 mesmo com o seu /22 no
  ar. Foi o que aconteceu em fevereiro de 2008, quando a Pakistan Telecom anunciou um /24 do YouTube e tirou o site
  do ar no mundo inteiro por cerca de duas horas.
- **Forged-origin hijack** (origem forjada): para não chamar atenção, o atacante monta um AS-path que termina no AS
  verdadeiro (`... 64500 22381`). A origem parece certa, mas o AS antes dela não é nenhum dos vizinhos conhecidos.

Hoje esses problemas costumam ser percebidos de dois jeitos: o cliente reclama, ou o gráfico de tráfego mostra uma
queda fora do padrão. Nos dois casos o NOC sabe que algo está errado, mas não sabe o quê, e só então alguém abre um
Looking Glass para conferir na mão. A verificação é sempre uma reação.

Este pipeline faz essa conferência sozinho. Em cada janela ele pergunta aos coletores do **RIS** (*Routing
Information Service*, do **RIPE NCC**, o registro regional de internet da Europa) como eles estão vendo cada
prefixo. O RIS tem roteadores espalhados pelo mundo, com sessões BGP com centenas de operadoras. Quando aparece um
problema, o evento abre na hora, com o motivo, e a interface do Prefect mostra a situação de todos os prefixos.
Quando o problema some, o evento é resolvido com a duração.

O intervalo padrão é de 15 minutos, mas pode cair para 1 minuto (veja [Decisões técnicas](#decisões-técnicas)).
Todo dia às 07:00 sai também um resumo das últimas 24 horas, como complemento para o início do turno do NOC.

## O que é verificado

A rede de exemplo é o bloco `131.108.184.0/22` do AS22381 (dados públicos), anunciado na internet como /22, dois /23
e quatro /24. O monitor vigia o que a rede anuncia: cada prefixo anunciado entra na lista com um mínimo de peers.
Os anúncios mudam com o tempo, então a lista fica num arquivo de configuração.

O arquivo [config/prefixos.yaml](config/prefixos.yaml) guarda as regras de negócio da rede: o ASN dono dos
prefixos, os vizinhos com quem ele tem contrato e o mínimo de peers de cada prefixo.

| Regra | Evento quando falha |
|---|---|
| O prefixo precisa ser visto por um mínimo de peers do RIS | `PERDA_VISIBILIDADE` |
| A origem (último AS do AS-path) precisa ser o AS da rede | `ROTA_SUSPEITA` |
| O AS logo antes da origem precisa estar na lista de vizinhos permitidos | `ROTA_SUSPEITA` |

Com a rede normal, as runs só gravam as leituras e nenhum evento é aberto. Se uma regra falhar, a run abre um evento
`ABERTO`. Enquanto o problema continua, as runs seguintes não abrem outro: o evento passa para `RESOLVIDO` quando o
prefixo volta ao normal, com início, fim e duração. Para ver um evento sem esperar um problema real, use as simulações
descritas em [Testar incidentes, retry e idempotência](#testar-incidentes-retry-e-idempotência).

## Arquitetura

![Arquitetura do monitor: prefect-server, deploy, worker e postgres no docker compose, consultando o RIPEstat](docs/arquitetura.svg)

| Serviço | Papel |
|---|---|
| `postgres` | Um Postgres com dois bancos: `prefect` (do Prefect server) e `monitor_bgp` (do pipeline, criado por [sql/init.sql](sql/init.sql)) |
| `prefect-server` | API, interface em http://localhost:4200 e agendamento das runs |
| `deploy` | Monta a imagem, cria o work pool `monitor-bgp`, roda o [deploy.py](deploy.py) e termina (Exited 0 é o esperado) |
| `worker` | Fica consultando o work pool e executa as runs. O código dos flows está dentro da imagem ([Dockerfile](Dockerfile)) |

Os dois flows:

**`verificar-prefixos`**, a cada 15 minutos ([flows/verificar.py](flows/verificar.py)):

```
consultar (1 task por prefixo, em paralelo com .map, com retry)
  -> avaliar (visibilidade, origem e vizinho)
  -> gravar (leitura da janela e abertura/resolução de eventos, numa transação)
  -> Artifact "situacao-prefixos" na interface (situação, peers, origem, vizinhos e motivo de cada prefixo)
```

**`resumo-diario`**, às 07:00 ([flows/resumo.py](flows/resumo.py)): para as 24 horas anteriores, calcula a
porcentagem de leituras em que cada prefixo estava visível, quantas tiveram rota suspeita, quantas ficaram sem
leitura por falha da API e quais eventos aconteceram. O resultado vai para o banco, para o log e para o Artifact
`resumo-24h`.

Tabelas do banco `monitor_bgp`:

| Tabela | Conteúdo | Chave primária (não se repete) |
|---|---|---|
| `leituras` | Uma linha por prefixo a cada janela: situação, peers, origens, vizinhos, motivo e tentativas de consulta | (janela, prefixo) |
| `eventos` | Só as mudanças de estado, com início, fim e duração | (prefixo, tipo, início), e no máximo um aberto por prefixo e tipo |
| `resumo_24h` | Disponibilidade e contagens de cada prefixo nas 24 horas antes de cada resumo | (fim do período, prefixo) |

A coluna `situacao` das leituras vale `OK`, `PERDA_VISIBILIDADE`, `ROTA_SUSPEITA` (ou as duas) ou `SEM_LEITURA`
(a API falhou em todas as tentativas).

## Ferramentas

| Ferramenta | Por que |
|---|---|
| **Prefect 3.7.6** | O pipeline é feito de execuções curtas e frequentes (96 por dia no intervalo padrão), com a mesma consulta repetida para cada prefixo. No Prefect isso é um flow Python com `.map`, `retries` na task e agendamento definido no próprio `deploy.py`. |
| **PostgreSQL 16** | Guarda o histórico e permite resolver a idempotência no próprio banco (chave primária, `ON CONFLICT` e índice único parcial). |
| **API RIPEstat (Looking Glass)** | Dados do RIPE RIS quase em tempo real, públicos e sem chave de acesso. O projeto roda sem nenhum cadastro. |
| **Docker Compose** | Sobe tudo com um comando, já com os deployments registrados. |

Por que não Airflow: funcionaria, mas o pipeline é pequeno e o Airflow pediria mais serviços (scheduler, webserver
e init) para o mesmo resultado. Por que não MLflow: não há modelo para treinar nem versionar.

## Como executar

Precisa de Docker com Docker Compose e acesso à internet (para a API do RIPEstat). Os comandos abaixo funcionam no
terminal do Linux, do macOS ou no Git Bash do Windows.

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

3. Abrir http://localhost:4200. Em **Deployments** aparecem `verificar-prefixos/agendado` e
   `resumo-diario/diario`; em **Work Pools > monitor-bgp**, o worker aparece como Online. As runs agendadas
   ficam em **Runs** (Scheduled).

4. Para não esperar a próxima janela: **Deployments > verificar-prefixos > agendado > Run > Quick run**. Ou pelo
   terminal:

   ```bash
   docker compose exec worker prefect deployment run verificar-prefixos/agendado
   ```

   No log da run aparece uma linha por prefixo, com a situação, o número de peers, a origem vista e o motivo do
   problema, se houver. A mesma informação fica em **Artifacts > situacao-prefixos**, uma tabela atualizada a cada run.

Para mudar a rede monitorada ou o intervalo, edite `config/prefixos.yaml` e rode `docker compose up -d --build` (o
arquivo vai dentro da imagem).

Para desligar: `docker compose down` (mantém o histórico) ou `docker compose down -v` (apaga também o banco).

## Testar incidentes, retry e idempotência

Um prefixo real dificilmente vai cair durante um teste, por isso há duas Variables do Prefect (criadas pelo
`deploy.py`) para simular problemas. Elas podem ser editadas em **Variables**, na interface, ou pelo terminal.
Leituras e eventos simulados ficam marcados com `simulado = true` no banco.

**Incidente.** Em `simular_incidente`, coloque o prefixo e o tipo de simulação:

| Tipo | O que acontece | Evento |
|---|---|---|
| `perda_visibilidade` | Só 1 peer continua vendo o prefixo | `PERDA_VISIBILIDADE` |
| `origem` | 3 peers passam a ver o AS64500 anunciando o prefixo (sequestro) | `ROTA_SUSPEITA` |
| `vizinho` | 3 peers veem a origem certa atrás do AS64500 (origem forjada) | `ROTA_SUSPEITA` |

O AS64500 é da faixa reservada para documentação. Se o tipo estiver escrito errado, o log avisa e a simulação é
ignorada.

Exemplo 1, o bloco inteiro deixando de ser visto:

```bash
docker compose exec worker prefect variable set simular_incidente '{"prefixo": "131.108.184.0/22", "tipo": "perda_visibilidade"}' --overwrite
docker compose exec worker prefect deployment run verificar-prefixos/agendado
```

O log mostra `ABERTO PERDA_VISIBILIDADE em 131.108.184.0/22: visto por 1 peers, mínimo 200`.

Exemplo 2, origem forjada num /24:

```bash
docker compose exec worker prefect variable set simular_incidente '{"prefixo": "131.108.185.0/24", "tipo": "vizinho"}' --overwrite
docker compose exec worker prefect deployment run verificar-prefixos/agendado
```

O log mostra `ABERTO ROTA_SUSPEITA em 131.108.185.0/24: AS64500 antes da origem AS22381 não é vizinho permitido`.

Para encerrar a simulação:

```bash
docker compose exec worker prefect variable set simular_incidente '{"prefixo": "", "tipo": ""}' --overwrite
```

Na run da janela seguinte, o log mostra `RESOLVIDO ... depois de 0:15:00`. Na mesma janela o evento continua aberto,
porque uma nova run da mesma janela só atualiza a leitura (veja idempotência, abaixo).

**Retry.** Mude `simular_falha_api` para `true` e rode um Quick run. As duas primeiras tentativas de cada consulta
falham, e a interface mostra as tasks em Retrying. A terceira dá certo, a run termina em Completed e a leitura fica
com `tentativas = 3` no banco. Depois volte para `false`.

```bash
docker compose exec worker prefect variable set simular_falha_api true --overwrite
docker compose exec worker prefect deployment run verificar-prefixos/agendado
docker compose exec worker prefect variable set simular_falha_api false --overwrite
```

Se a API falhar de verdade em todas as tentativas, a leitura fica com situação `SEM_LEITURA` e a run termina em
Failed, mas nenhum evento é aberto: falha da API não é problema na rede.

**Idempotência.** Rode dois Quick runs seguidos, na mesma janela de 15 minutos. A consulta abaixo continua
mostrando 7 leituras para a janela, e nenhum evento é aberto de novo:

```bash
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT janela, count(*) FROM leituras GROUP BY 1 ORDER BY 1 DESC LIMIT 3"
```

**Resumo das últimas 24 horas.** Para gerar sem esperar as 07:00 (o resumo cobre as 24 horas até o momento do
Quick run, incluindo as simulações):

```bash
docker compose exec worker prefect deployment run resumo-diario/diario
```

## Consultar o banco

Os comandos abaixo imprimem o resultado (horários de Brasília) e voltam para o terminal:

```bash
# eventos, do mais recente para o mais antigo
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT prefixo, tipo, status, inicio, duracao, motivo, simulado FROM eventos ORDER BY inicio DESC"

# última leitura de cada prefixo
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT DISTINCT ON (prefixo) prefixo, janela, situacao, peers, tentativas, motivo FROM leituras ORDER BY prefixo, janela DESC"

# leituras com problema, com retry ou sem leitura (falha da API)
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT janela, prefixo, situacao, tentativas, simulado, motivo FROM leituras WHERE situacao <> 'OK' OR tentativas > 1 ORDER BY janela DESC LIMIT 20"

# resumos de 24 horas
docker compose exec postgres psql -U monitor -d monitor_bgp -c "SELECT periodo_fim, prefixo, leituras, disponibilidade, leituras_rota_suspeita, sem_leitura, eventos FROM resumo_24h ORDER BY periodo_fim DESC, prefixo"
```

Sem o `-c "..."`, o `psql` abre em modo interativo; para sair, digite `\q`.

## Decisões técnicas

**Looking Glass, um prefixo por consulta.** O Looking Glass do RIPEstat responde com menos de um minuto de atraso,
mas só pelo prefixo exato. Consultar o /22 não traz os /23 e /24. Outra consulta da API lista os mais específicos, mas
com horas de atraso. Por isso o pipeline consulta cada um dos 7 prefixos anunciados.

**Só o que é anunciado.** A lista de prefixos é a mesma que a rede anuncia e cadastra no RPKI: um ROA para cada
prefixo anunciado, sem `maxLength` folgado, como recomenda a RFC 9319. Prefixo que não é anunciado não entra, porque
não tem visibilidade para medir. Se alguém anunciar um pedaço do bloco que a rede não usa, quem barra é o ROA, que
torna esse anúncio inválido nos roteadores que validam RPKI.

**Intervalo: 15 minutos por padrão, 1 minuto no mínimo.** Em monitoramento, quanto antes o alerta sair, melhor. Os 15
minutos são para rodar a demonstração sem nenhum cadastro: são 7 consultas por janela, 672 por dia. O RIPEstat não tem
limite de consultas, mas pede que quem passa de 1.000 por dia com frequência registre o identificador da aplicação
(`sourceapp`, já enviado em toda consulta). Com o registro, o intervalo pode cair para 1 minuto, o mínimo do
agendamento por cron, trocando só o `intervalo_minutos` no `config/prefixos.yaml`. Como o Looking Glass tem menos de
um minuto de atraso, o problema aparece em cerca de 1 a 2 minutos. Alertar em segundos já pede outra arquitetura: um
serviço sempre ligado recebendo as atualizações BGP em streaming (o RIPE oferece isso no RIS Live), em vez de runs
agendadas.

**Idempotência pela janela.** A janela de cada run vem do horário em que ela foi agendada, e não do relógio. Uma run
agendada para 10:15 grava na janela 10:15, mesmo que execute atrasada ou seja tentada de novo. A leitura é gravada com
`ON CONFLICT (janela, prefixo) DO UPDATE`, e o evento com chave única, mais um índice que impede dois eventos abertos
para o mesmo prefixo e tipo. Rodar de novo não duplica nada. O resumo segue a mesma ideia: o fim do período é o
horário agendado da run.

**Só mudança de estado vira evento.** O evento abre na run que encontrou o problema, e as runs seguintes não repetem
o mesmo alerta. O evento resolvido já traz a duração do problema, que é o que o NOC precisa para o histórico e
o SLA.

**Falha da API não é alerta.** A consulta tem 3 novas tentativas, com 20 segundos entre elas. Se ainda assim falhar, a
leitura é gravada como `SEM_LEITURA`, a run termina em Failed e nenhum evento é aberto. Gravar zero peers geraria um
falso alerta de perda de visibilidade. O resumo mostra as janelas sem leitura separadas da disponibilidade.

**Mínimo de peers por prefixo.** Cada prefixo tem o seu mínimo, porque numa rede real um /24 pode ser visto por bem
menos redes que o bloco maior. No exemplo, os 7 prefixos são vistos por cerca de 340 a 350 peers, e o mínimo é 200.

**Vizinho da origem.** Pega a origem forjada sem consulta extra, porque o AS-path já vem na resposta. A lista de
vizinhos vem dos contratos da rede com as operadoras. Um vizinho novo e legítimo gera alerta até alguém atualizar a
lista, o que também é útil para o NOC. Quem forjar dois saltos do caminho passa por esta verificação; a proteção
completa depende do **RPKI** (*Resource Public Key Infrastructure*) e de validação de caminho nos próprios roteadores.

**Sem guardar a resposta bruta.** A resposta da API para o /22 chega a cerca de 170 KB (traz as communities de cada
peer). Guardando todas, seriam uns 50 MB por dia. A tabela `leituras` guarda só o que as regras usam.

**Um compose só, com deploy automático.** O serviço `deploy` registra os deployments e as Variables a cada `up`, e o
worker só sobe depois que ele termina com sucesso. Não existe passo manual de deploy.

## Estrutura

```
config/prefixos.yaml   regras da rede: intervalo, ASN, vizinhos permitidos, prefixos e mínimos de peers
flows/ripestat.py      consulta ao Looking Glass
flows/regras.py        regras de visibilidade, origem e vizinho, e a simulação de incidentes
flows/banco.py         gravações no Postgres (leituras, eventos e resumo)
flows/verificar.py     flow verificar-prefixos (a cada 15 minutos)
flows/resumo.py        flow resumo-diario (07:00, últimas 24 horas)
deploy.py              registra os deployments e cria as Variables
sql/init.sql           cria o banco monitor_bgp e as tabelas
Dockerfile             imagem do worker e do deploy
docker-compose.yml     postgres, prefect-server, deploy e worker
docs/arquitetura.svg   diagrama da arquitetura
```

## Problemas comuns

- **Porta 4200 em uso:** outro Prefect rodando na máquina. Pare o outro antes de subir.
- **`prefect-server` não sobe com erro de autenticação no log:** o volume do Postgres foi criado antes com outra senha
  (o Postgres guarda a senha da primeira subida). `docker compose down -v` e `docker compose up -d`.
- **Tabelas do `monitor_bgp` não foram criadas:** o Docker não conseguiu montar o `sql/init.sql`. Deixe o projeto num
  disco local (pastas sincronizadas com a nuvem podem não ser montadas) e rode `docker compose down -v` e
  `docker compose up -d`.
- **Mudou o código ou a configuração:** `docker compose up -d --build`.

## Próximos passos

- Enviar os eventos por e-mail ou Telegram.
- Receber as atualizações em streaming (RIS Live) para alertar em segundos.
- Monitorar prefixos IPv6.
- Painel com o histórico de disponibilidade.
