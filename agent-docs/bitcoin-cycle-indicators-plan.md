# BEC — Bitcoin Cycle Indicators, Market Risk Score & Indicator Confluence

## 1. Context and objective

Pretendo evoluir o BEC na componente Market Analysis, introduzindo indicadores de valorização e análise dos ciclos de longo prazo do Bitcoin, com particular interesse nos ciclos históricos de aproximadamente quatro anos.

O objetivo desta fase é desenvolver uma infraestrutura de análise, monitorização, visualização e alertas que permita identificar potenciais zonas de subvalorização e sobrevalorização do Bitcoin através da confluência de múltiplos indicadores.

**Nesta fase não devem ser implementadas estratégias de trading baseadas nestes indicadores.**

Não modificar as estratégias existentes, sinais de compra e venda, execução de ordens, gestão de posições, take-profit ou qualquer outro comportamento de trading em produção.

A utilização dos indicadores em estratégias de trading e respetivos backtests será considerada numa fase posterior.

## 2. Research and initial codebase analysis

Antes de implementar:

- Analisar a arquitetura atual do BEC.
- Analisar a implementação da página `market_indicators_dashboard`.
- Analisar a implementação existente de Bitcoin Supply in Profit / Loss.
- Identificar os serviços e módulos utilizados para obter dados on-chain, particularmente a integração com o Bitview.
- Identificar os mecanismos de armazenamento, cache e atualização dos indicadores.
- Analisar o sistema de settings, triggers e alertas Telegram.
- Identificar os componentes gráficos e estilos já utilizados no Streamlit.
- Reutilizar a infraestrutura existente sempre que possível.
- Evitar duplicação de código e criação desnecessária de serviços paralelos.
- Apresentar um plano de implementação indicando os ficheiros a alterar, novos módulos, alterações à base de dados e riscos de regressão.

Utilizar como referências conceptuais:

https://studio.glassnode.com/dashboards/signal-btc-cycle-extreme-oscillators?a=BTC

https://research.glassnode.com/the-week-onchain-week-48-2026/

https://research.glassnode.com/mastering-the-mvrv-ratio/

https://bitview.space/

https://bitview.space/api

A abordagem da Glassnode baseada na confluência de indicadores é especialmente relevante. Não é necessário reproduzir indicadores proprietários da Glassnode ou Benjamin Cowen, mas desenvolver uma solução própria, transparente e reproduzível.

## 3. New Market Analysis indicators

Adicionar suporte para:

1. Bitcoin MVRV Ratio
2. Bitcoin Puell Multiple
3. Bitcoin LTH-SOPR
4. Bitcoin Price / SMA 200W
5. Bitcoin STH-MVRV

Integrar estes indicadores com o já existente Bitcoin Supply in Profit / Loss.

A navegação na secção Market Analysis deverá incluir:

- Market Indicators Dashboard
- Bitcoin Supply in Profit / Loss
- Bitcoin MVRV Ratio
- Bitcoin Puell Multiple
- Bitcoin LTH-SOPR
- Bitcoin Price / SMA 200W
- Bitcoin STH-MVRV

Manter a nomenclatura e interface em inglês.

Não alterar desnecessariamente a estrutura dos restantes menus.

## 4. Data sources and indicator definitions

Priorizar fontes de dados já utilizadas pelo BEC, nomeadamente o Bitview.

Consultar a documentação atual da API e identificar os endpoints e séries corretos. Não assumir identificadores de séries sem os validar.

Obter históricos diários tão extensos quanto possível.

### 4.1 MVRV Ratio

Market Cap / Realized Cap.

Initial bottom threshold: 1.0.

Initial top threshold: 3.5.

### 4.2 Puell Multiple

Daily BTC issuance value in USD divided by its 365-day moving average.

Initial bottom threshold: 0.5.

Initial top threshold: 4.0.

Caso seja necessário calcular localmente, utilizar a emissão de BTC, sem incluir indevidamente as transaction fees na definição tradicional.

### 4.3 LTH-SOPR

Spent Output Profit Ratio relativo aos long-term holders.

Validar a definição da população LTH, normalmente associada a moedas com idade igual ou superior a aproximadamente 155 dias, e documentar as diferenças metodológicas da fonte.

Initial bottom threshold: 1.0.

Provisional top threshold: 10.0.

Utilizar inicialmente uma SMA de sete dias para análise de extremos, mantendo também a série original disponível.

### 4.4 Price / SMA 200W

BTC/USD price divided by the 200-week simple moving average.

Initial bottom threshold: 1.0.

Provisional top threshold: 3.0.

Reutilizar os históricos de preço já disponíveis, desde que tenham profundidade suficiente.

A SMA deve utilizar 200 fechos semanais concluídos, com uma convenção temporal UTC consistente. Não utilizar informação de semanas futuras nem substituir silenciosamente a SMA 200W por uma SMA 200D ou SMA 1400D.

### 4.5 STH-MVRV

Market Value to Realized Value ratio relativo aos short-term holders.

Initial bottom threshold: 0.85.

Provisional top threshold: 1.30.

Se a série não estiver disponível diretamente, avaliar o cálculo através do preço BTC e STH Realized Price, validando a compatibilidade das metodologias.

### 4.6 Supply in Profit / Loss

Reutilizar integralmente a implementação existente.

Preservar os thresholds e configurações dos utilizadores.

Caso não existam valores configurados, considerar como referências iniciais 50% para o extremo inferior e 95% para o extremo superior.

Supply in Profit e Supply in Loss devem contribuir como uma única componente de risco, evitando duplicação do peso.

### 4.7 Threshold validation

Os thresholds indicados neste documento são hipóteses iniciais de investigação, não valores comprovados nem uma reprodução exata da Glassnode.

Antes de finalizar os defaults:

- Consultar documentação e investigação credível.
- Avaliar as definições dos dados utilizados.
- Inspecionar o comportamento histórico nos diferentes ciclos de Bitcoin.
- Identificar thresholds que necessitem de revisão.
- Documentar as referências, limitações e justificação dos valores selecionados.
- Não otimizar thresholds em função da rentabilidade histórica.

Todos os thresholds devem ser configuráveis.

## 5. Data architecture

Criar ou evoluir uma camada comum para gestão dos indicadores, seguindo os padrões existentes no BEC.

Cada indicador deverá disponibilizar, quando aplicável:

- Unique indicator identifier.
- Display name.
- Description and calculation methodology.
- Data provider.
- Raw historical values.
- Processed historical values.
- Latest valid value.
- Observation timestamp.
- Data retrieval timestamp.
- Unit.
- Bottom threshold.
- Neutral/reference value.
- Top threshold.
- Normalized risk score.
- Extreme state.
- Data freshness status.
- Historical coverage.
- Alert configuration.

Implementar caching e atualização incremental do histórico sempre que possível.

Evitar pedidos repetidos à API em cada rerun do Streamlit.

Separar a lógica de obtenção de dados, cálculo dos indicadores, cálculo de risco, visualização e alertas.

Garantir tratamento adequado de timeouts, rate limits, dados duplicados, valores inválidos, dados incompletos e períodos sem observações.

Não substituir dados em falta por zero.

Utilizar os mecanismos atuais de logging, configuração e persistência do BEC.

## 6. Individual Indicator Risk Score

Cada indicador deverá ter um Risk Score normalizado entre 0 e 100.

- 0: Extreme Undervaluation.
- 100: Extreme Overvaluation.

O Risk Score não representa uma probabilidade de queda do preço.

Implementar dois métodos distintos de normalização.

### Method A — Historical Percentile

Método principal inicial.

Calcular o percentil do valor do indicador relativamente aos quatro anos anteriores de observações válidas, utilizando apenas informação disponível até à data de cálculo.

Utilizar uma janela móvel temporal de quatro anos como configuração inicial.

Definir uma cobertura histórica mínima explícita. Não produzir um score artificialmente preciso quando o histórico é insuficiente.

Permitir configurar a janela histórica e, opcionalmente, utilizar expanding historical percentiles.

Não utilizar dados futuros para normalizar observações históricas.

### Method B — Threshold-Based Risk

Método alternativo para comparação.

Normalizar o indicador através de uma função monotónica, utilizando bottom, neutral e top thresholds como referências.

Mapear:

- Bottom threshold para Risk Score 20.
- Neutral threshold para Risk Score 50.
- Top threshold para Risk Score 80.

Utilizar interpolação consistente e limitar o resultado ao intervalo 0–100.

Definir referências neutras justificadas por indicador. Avaliar uma transformação logarítmica para indicadores de rácios com distribuições fortemente assimétricas.

Garantir continuidade, monotonicidade e transparência da função.

Não otimizar estes parâmetros com base em resultados de trading.

## 7. Bitcoin Cycle Risk Score

Criar um Risk Score agregado utilizando os seis componentes:

- MVRV Ratio.
- Puell Multiple.
- LTH-SOPR.
- Price / SMA 200W.
- STH-MVRV.
- Supply in Profit / Loss.

Todos os indicadores devem contribuir com o mesmo peso: 1/6.

O Risk Score agregado corresponde à média aritmética dos scores individuais.

Utilizar a seguinte classificação:

- 0 <= Risk < 20: Extreme Undervaluation.
- 20 <= Risk < 40: Undervaluation.
- 40 <= Risk < 60: Neutral.
- 60 <= Risk < 80: Overvaluation.
- 80 <= Risk <= 100: Extreme Overvaluation.

Todos os indicadores devem utilizar o mesmo método de normalização para o cálculo de um determinado score agregado.

Não combinar silenciosamente scores calculados por métodos diferentes.

Quando existirem indicadores indisponíveis ou desatualizados:

- Identificar explicitamente os indicadores afetados.
- Apresentar Data Coverage, por exemplo 5/6.
- Permitir apresentar um score parcial claramente identificado.
- Não confundir o score parcial com o score completo.
- Desativar, por defeito, alertas do score agregado quando a cobertura estiver incompleta.
- Não interpretar dados em falta como ausência de risco.

Preservar informação suficiente para calcular e visualizar a evolução histórica do Risk Score.

## 8. Indicator Confluence

A confluência de indicadores é um objetivo central desta funcionalidade.

Para além do Risk Score, calcular:

- Bottom Confluence: número de indicadores em extremo inferior.
- Top Confluence: número de indicadores em extremo superior.
- Net Confluence: Top Confluence minus Bottom Confluence.
- Neutral Indicators.
- Available Indicators.

Os estados de extremos devem ser determinados pelos thresholds individuais dos valores dos indicadores, independentemente da normalização escolhida.

Utilizar inicialmente:

- BOTTOM: indicador <= bottom threshold.
- TOP: indicador >= top threshold.
- NEUTRAL: indicador entre os dois thresholds.
- UNAVAILABLE: indicador indisponível ou desatualizado.

Permitir consultar os estados atuais e históricos.

Não interpretar automaticamente a confluência como ordem de compra ou venda.

## 9. Redesign of market_indicators_dashboard

Redesenhar a página `market_indicators_dashboard` para criar uma visão centralizada, moderna e visualmente apelativa do estado do mercado de Bitcoin.

Manter coerência com o design do BEC.

Evitar um dashboard excessivamente carregado.

Garantir compatibilidade com os temas light e dark do Streamlit e diferentes dimensões de ecrã.

### 9.1 Market Overview

Apresentar:

- BTC/USD current price.
- Bitcoin Cycle Risk Score.
- Risk classification.
- Bottom Confluence.
- Top Confluence.
- Data Coverage.
- Last update timestamp.
- Selected normalization method.

Apresentar o Risk Score através de um gauge semicircular ou componente equivalente, com escala de 0 a 100.

Utilizar uma escala cromática contínua de verde a vermelho:

Green → Light Green → Yellow → Orange → Red.

O verde representa potencial subvalorização e o vermelho potencial sobrevalorização.

### 9.2 Individual Indicator Overview

Apresentar os seis indicadores utilizando cards compactos ou linhas visualmente organizadas.

Cada indicador deverá apresentar:

- Indicator name.
- Latest raw value.
- Individual Risk Score.
- Colored progress bar.
- Bottom threshold.
- Top threshold.
- Extreme state.
- Data freshness.
- Link to the respective indicator analysis page.

As progress bars devem apresentar cores relacionadas com a posição na escala de risco.

Preferencialmente utilizar um gradiente contínuo com um marcador correspondente ao score atual.

Não utilizar progress bars monocromáticas que dificultem a interpretação da zona de risco.

O estado deve também ser apresentado em texto, para não depender exclusivamente das cores.

Opcionalmente incluir pequenos sparklines com a evolução recente dos indicadores, caso não prejudiquem a performance ou legibilidade.

### 9.3 Bitcoin Risk Score History

Criar um gráfico interativo Plotly com:

- BTC/USD price em escala logarítmica.
- Historical Bitcoin Cycle Risk Score.
- Individual y-axes.
- Risk zones com fundos coloridos.
- Bottom and top risk thresholds.
- Identificação dos cruzamentos relevantes.
- Hover information.
- Date range selectors.
- Full history option.

Permitir visualizar os diferentes métodos de normalização separadamente.

### 9.4 Cycle Extremes Confluence Heatmap

Criar uma heatmap inspirada no dashboard de extremos de ciclo da Glassnode.

Cada linha representa um indicador.

O eixo horizontal representa o tempo.

Utilizar:

- Green: bottom extreme.
- Red: top extreme.
- Neutral color: neutral state.
- Distinct missing-data color: unavailable.

Incluir hover com data, valor do indicador, Risk Score, thresholds e estado.

Permitir selecionar o intervalo temporal e, se necessário para performance, disponibilizar agregação semanal ou mensal com metodologia explicitamente documentada.

### 9.5 Historical Confluence Summary

Criar um gráfico histórico de Bottom Confluence e Top Confluence.

Permitir comparar os períodos de elevada confluência com a evolução do preço de Bitcoin.

Não utilizar uma representação líquida que esconda a existência simultânea de sinais de topo e fundo.

## 10. Individual indicator pages

Cada novo indicador deverá ter uma página dedicada, reutilizando componentes comuns.

Apresentar:

- Current value.
- Individual Risk Score.
- Risk classification.
- Bottom and top thresholds.
- Historical raw indicator chart.
- Optional smoothed indicator series.
- BTC/USD historical price.
- Extreme zones.
- Historical threshold crossings.
- Data source and methodology.
- Last valid observation.
- Data update status.
- Alert settings.

Utilizar gráficos Plotly com zoom, hover e seleção do período temporal.

Os thresholds utilizados nos gráficos, cálculo de estados e alertas devem ser obtidos da mesma configuração centralizada.

Evitar hardcoded thresholds repetidos em diferentes módulos.

## 11. Settings and configuration

Reutilizar o sistema de settings do BEC e os mecanismos de configuração existentes.

Disponibilizar, por indicador:

- Enabled.
- Bottom threshold.
- Neutral threshold.
- Top threshold.
- Smoothing period, quando aplicável.
- Alerts enabled.
- Bottom alerts enabled.
- Top alerts enabled.
- Recovery alerts enabled, quando aplicável.

Global settings:

- Risk normalization method.
- Historical percentile lookback.
- Minimum required historical coverage.
- Risk Score low threshold.
- Risk Score high threshold.
- Bottom Confluence alert threshold.
- Top Confluence alert threshold.
- Risk Score alerts enabled.
- Confluence alerts enabled.
- Alert cooldown.
- Data freshness policy.

Os pesos devem permanecer iguais nesta fase. Não implementar otimização automática dos pesos.

Validar configurações inválidas, nomeadamente thresholds fora de ordem e períodos negativos.

Preservar todas as configurações existentes dos utilizadores.

## 12. Telegram alerts

Reutilizar a infraestrutura existente de alertas Telegram do Bitcoin Supply in Profit / Loss.

Adicionar suporte para:

### Individual indicator alerts

- Bottom threshold crossing.
- Top threshold crossing.
- Exit from bottom zone.
- Exit from top zone.

### Aggregate Risk Score alerts

- Crossing below the low-risk threshold.
- Crossing above the high-risk threshold.
- Optional recovery alerts.

### Indicator Confluence alerts

- Bottom Confluence reaches configured threshold.
- Top Confluence reaches configured threshold.
- Optional alert when confluence returns below threshold.

Utilizar inicialmente 4/6 indicadores como referência para alertas de confluência.

Cada mensagem deverá incluir, quando aplicável:

- Indicator or event name.
- BTC/USD price.
- Previous value.
- Current value.
- Threshold.
- Individual Risk Score.
- Aggregate Risk Score.
- Bottom and Top Confluence.
- List of active extreme indicators.
- Observation timestamp.
- BEC instance identification, seguindo o padrão existente.

Os alertas devem ser enviados em função da mudança de estado e não continuamente enquanto o indicador permanecer na mesma zona.

Persistir o último estado conhecido e os eventos enviados para evitar duplicados, incluindo após reinício do BEC.

Considerar cooldown e mecanismos opcionais de hysteresis para evitar notificações repetidas junto aos thresholds.

Definir comportamento seguro na primeira execução: inicializar o estado sem gerar uma avalanche de alertas históricos.

Não enviar alertas baseados em dados incompletos, inválidos ou desatualizados.

Os novos alertas devem ser informativos e independentes das estratégias de trading.

## 13. Historical integrity and future backtesting compatibility

Embora esta fase não inclua trading, preparar a arquitetura para utilização futura dos indicadores em backtesting.

Garantir:

- No look-ahead bias.
- Utilização exclusiva de observações disponíveis à data do cálculo.
- Normalização histórica causal.
- Consistência temporal UTC.
- Distinção entre observation time e data availability time, quando disponível.
- Preservação dos dados originais.
- Documentação de eventuais revisões históricas da fonte.
- Warm-up periods explícitos.
- Configuração reproduzível dos cálculos.

A atualização de dados não deve recalcular incorretamente o passado utilizando informação futura.

Distinguir históricos recalculados retrospetivamente de scores efetivamente observados em tempo real, quando existirem diferenças de disponibilidade ou revisão dos dados.

Não implementar estratégias de trading nesta fase.

## 14. Database and migrations

Avaliar a estrutura atual da base de dados SQLite e decidir se é necessário criar tabelas adicionais ou reutilizar a infraestrutura existente.

As alterações deverão:

- Ser backward compatible.
- Ser idempotentes.
- Preservar os dados e settings existentes.
- Garantir integridade e unicidade das observações e eventos.
- Evitar crescimento desnecessário da base de dados.
- Permitir atualização e consulta incremental dos históricos.
- Persistir os estados necessários aos alertas.

Não criar novas tabelas ou ficheiros sem justificação arquitetural.

## 15. Testing

Adicionar testes para:

- Parsing e validação dos dados das APIs.
- Cálculo dos indicadores.
- Cálculo correto da SMA 200W.
- Historical percentile normalization.
- Threshold-based normalization.
- Risk Score bounds.
- Equal-weight aggregate Risk Score.
- Bottom and Top Confluence.
- Threshold crossing detection.
- Alert deduplication.
- Alert persistence after restart.
- Missing and stale data handling.
- Database migrations.
- Historical calculations without look-ahead bias.

Utilizar fixtures históricas para permitir testes sem dependência permanente de APIs externas.

Validar também:

- Funcionamento das páginas Streamlit.
- Compatibilidade light/dark.
- Performance do dashboard.
- Ausência de regressões nas estratégias de trading.
- Ausência de efeitos sobre posições e ordens em produção.

## 16. Implementation phases

Phase 1 — Codebase audit and technical design.

Phase 2 — Data source validation and historical data integration.

Phase 3 — Common indicator architecture and individual indicator calculations.

Phase 4 — Individual and aggregate Risk Score calculations.

Phase 5 — Individual Market Analysis pages.

Phase 6 — Market Indicators Dashboard redesign, Risk History and Confluence Heatmap.

Phase 7 — Settings, threshold management and Telegram alerts.

Phase 8 — Tests, documentation, performance validation and regression checks.

Desenvolver de forma incremental, com alterações pequenas, coerentes e testáveis.

## 17. Acceptance criteria

A implementação será considerada concluída quando:

- Os cinco novos indicadores estiverem disponíveis no menu Market Analysis.
- O indicador existente Supply in Profit / Loss continuar funcional.
- Todos os indicadores apresentarem dados históricos e valores atuais corretamente identificados.
- O dashboard apresentar os seis indicadores de forma clara e moderna.
- Cada indicador apresentar uma progress bar colorida de risco.
- O Risk Score agregado utilizar pesos iguais.
- Os scores históricos forem calculados sem informação futura.
- Existirem gráficos históricos do Risk Score e da confluência.
- Os thresholds estiverem centralizados e configuráveis.
- Os extremos forem identificados nos gráficos.
- Os alertas Telegram funcionarem sem duplicação.
- Dados inválidos ou desatualizados forem explicitamente identificados.
- As configurações existentes forem preservadas.
- Nenhuma estratégia de trading tiver sido alterada.
- Os testes relevantes estiverem concluídos.
- A documentação explicar as fórmulas, fontes, thresholds, limitações e decisões arquiteturais.

## 18. Expected deliverables

Apresentar:

- Implementation plan.
- List of modified and new files.
- Data source and endpoint mapping.
- Indicator methodology documentation.
- Database migration description.
- Screenshots or visual review of the dashboard.
- Test results.
- Known limitations.
- Deployment and rollback instructions.
- Summary of all decisions that were not explicitly specified.

Não efetuar deployment automático nas instâncias de produção.

Começar pela auditoria do projeto e apresentação do plano técnico detalhado, antes de avançar para alterações significativas no código.

## 19. Technical audit and implementation sequence

The Market Analysis navigation is registered in `bec/dashboard.py`. The current
dashboard in `pages/market_indicators_dashboard.py` reads
`bec/market_indicators/summary.py`, which presents two views of the same
Supply in Profit/Loss component. The detail page already uses Plotly and reads
the SQLite cache through `bec/market_indicators/supply_profit_loss.py`. That
module updates Bitview observations through the daily `btc_supply_profit_loss_1d`
job. The observed date and retrieval timestamp are stored separately. SQLite
settings hold the existing thresholds and alert flags. The sent-alert table
deduplicates by signal, event type and date.

| Indicator | Source and integration |
| --- | --- |
| Supply in Profit/Loss | Reuse the existing Bitview daily cache and settings. The existing top alert defaults to 95%, the extreme-top alert to 98%, and the profit/loss crossover is a separate event. Count supply once in the aggregate. |
| Price / SMA 200W | `price` at `day1`. Bitview uses historical exchange prices before block 340,000 and an on-chain price estimate thereafter. The daily sample is the last block at or before period end. A close labelled Sunday enters the ratio at the end of Sunday UTC. |
| MVRV | `mvrv` at `day1`. Market cap divided by realized cap using all UTXOs. |
| Puell Multiple | `puell_multiple` at `day1`. Trailing 24-hour claimed block subsidy in USD divided by its trailing 365-day average. Fees are excluded. Both windows are sampled at the last block at or before day end. |
| LTH-SOPR | `lth_sopr_24h` at `day1`. Trailing 24-hour spend-time value divided by creation-time value for UTXOs at least 150 days old. Preserve the raw ratio. Use a seven-day SMA for scoring and require seven valid consecutive UTC observations. |
| STH-MVRV | `sth_mvrv` at `day1`. Market cap divided by realized cap for UTXOs younger than 150 days. |

The four on-chain identifiers, their metadata and their daily vectors were
verified against the live public API. The provider's 150-day cohort definition
applies to both holder indicators. Use Glassnode research as context for
testing provisional thresholds against Bitview history.

`fetch_bitview_cycle_history()` in `bec/market_indicators/bitview_cycle.py`
requests full history through `GET /api/series/bulk` in two batches because
the six full vectors exceed the per-request weight limit. The `date` vector
establishes UTC dates. Both batches use the same exclusive date bound and
must have matching index bounds. The returned history includes the raw
LTH-SOPR and its SMA, Price / SMA 200W, five causal percentile scores and
threshold scores when callers provide anchors. Provider history can be
revised and retrieval time describes the snapshot, so these are retrospective
calculations. This direct fetch is also available for inspecting the provider independently
of SQLite.

The live check on December 11, 2026 loaded 6,553 date rows through December 10.
The valid MVRV, STH-MVRV and price histories start on August 16, 2010. Puell
Multiple starts on August 16, 2011, raw LTH-SOPR on January 18, 2011, and
Price / SMA 200W on June 15, 2014. All five percentile scores were available
for the last closed day.

1. Add isolated calculation code in `bec/market_indicators/cycle.py` and focused
   unit tests. Start with Price / SMA 200W using closed UTC Sundays and explicit
   gaps. Score each valid observation using its own historical context.
2. Validate Bitview payloads and coverage. Extend the existing Bitview integration
   without coupling the new series' failures to the Supply in Profit/Loss job.
   If a new cache is needed, use one observations table keyed by indicator and
   date, with raw values and retrieval time. The existing supply table remains
   the source for Supply in Profit/Loss. The first calculation increment needs
   no migration.
3. Build the indicator pages with shared Plotly code, then wire Market Analysis
   navigation and replace the dashboard's display with six indicators, coverage,
   risk history and confluence. Preserve the existing supply detail route and
   test the dashboard under both themes.
4. Add validated settings and informational alerts after the history path is
   tested. Reuse Telegram and the existing alert ledger where appropriate.
   Add persistent state for transitions and cooldowns, accounting for restart,
   duplicate delivery and observations that arrive out of order. Seed alert state
   on first run. Require complete aggregate coverage by default.

Key regression checks cover missing weekly closes, date alignment, historical
look-ahead, independent failure of data sources, existing supply thresholds and
alert delivery. Unit test the first increment with local fixture data. Later
increments need a staging run with real provider data and Telegram disabled
until the first-run and deduplication behavior has been verified. Rollback of
the first increment consists of reverting its code. It writes no runtime data.

References: [Bitview API workflow](https://bitview.space/llms.txt),
[Glassnode MVRV research](https://research.glassnode.com/mastering-the-mvrv-ratio/),
[Glassnode cycle-extremes dashboard](https://studio.glassnode.com/dashboards/signal-btc-cycle-extreme-oscillators?a=BTC).

### Initial calculation defaults

The percentile uses four calendar years of preceding UTC dates, including
the date at the start of the window. It requires observations for at least 80%
of the calendar days in the window and gives ties half weight. Both values are
parameters of the calculation. The threshold method uses piecewise linear
interpolation and clips the ends to 0 and 100. Indicator-neutral defaults
will be selected after inspecting the provider's historical series.

### Market Analysis dashboard integration

The Market Indicators Dashboard shows the five Bitview-backed ratios, their
historical risk percentiles, observation dates and availability. Each ratio
has a separate page under Market Analysis. It overlays BTC/USD and the
indicator on a common date axis with two logarithmic scales, a 1× reference,
period controls, and an explanation of how to read the indicator. LTH-SOPR shows both the daily and seven-day
series. Glassnode links provide independent methodology references. The
Supply in Profit/Loss tables and detail links continue to use the existing
SQLite-backed summary.

The dashboard loads the calculated view from SQLite and caches the view in
Streamlit for 15 minutes, with a new cache key at midnight UTC. The dashboard
only reads SQLite. It labels an indicator delayed when its latest valid date
is older than the last closed UTC day.

### Incremental refresh and migration

Additive migration 14 creates `Onchain_Btc_Cycle_History`, keyed by UTC date.
SQLite stores the five raw series and their retrieval timestamp. The first
successful refresh downloads the complete history in two API batches.
Subsequent refreshes request from the day after the latest saved date up to
the current UTC date (exclusive). Short catch-ups use one batch. The update
is skipped when the last closed date is already present. A transaction
inserts the observations and duplicate dates preserve the first saved
snapshot. Provider revisions to dates already saved are outside this refresh
policy. The SMA and percentiles are calculated from the full local history.

The Bitview bulk endpoint accepted all six series in a single request for
December 8–10, 2026, returning 717 bytes. A one-day request ending at the same
exclusive UTC boundary returned 592 bytes. All vectors had matching bounds.
The end-to-end check used a temporary SQLite database and observed 6,551
initial rows, two incremental rows, zero requests when current and five
latest percentiles from local history.

Use the versioned SQLite migration workflow for deployment. The existing
jobs runner seeds `btc_cycle_indicators_1d` as enabled and dispatches it at
00:00 UTC, independently of dashboard sessions and exchange trading settings.
The first successful run backfills an empty table. After a missed or failed
run, the next successful run catches up from the newest stored date. To run
the refresh once, use `python update_bitcoin_cycle.py` from the directory
containing the app database. Disable the job in Scheduled Jobs to stop
refreshes while retaining the stored history.
