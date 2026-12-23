# Zonas de valorização do Bitcoin no BEC

Quem consulta o Market Analysis deve conseguir identificar períodos de possível subvalorização e sobrevalorização nos três gráficos em falta. A legenda deve explicar o que cada cor mede e distinguir as referências históricas da Glassnode dos critérios propostos pelo BEC.

## Âmbito aprovado

Manter o preço do BTC sobreposto, a linha de equilíbrio a 1× e os controlos atuais. Usar verde para o extremo inferior e vermelho para o superior. Fora dessas condições, deixar o fundo neutro. Os extremos dão contexto histórico e não preveem uma inversão.

| Indicador | Verde | Vermelho | O que o utilizador vê |
|---|---|---|---|
| LTH-SOPR | Média de 7 dias < 0,50× | Rácio diário ≥ 10× | Perdas realizadas acentuadas ou realização de lucros excecional pelos detentores de longo prazo |
| Price / SMA 200W | Três níveis fixos até 1,20× | Três níveis dinâmicos a partir do percentil 80, com preço acima da média | Proximidade à média ou afastamento elevado face aos quatro anos anteriores |
| STH-MVRV | Rácio diário ≤ 0,80× | Rácio diário ≥ 1,20× | Perda ou lucro por realizar de pelo menos 20% para os detentores de curto prazo |

LTH-SOPR e STH-MVRV terão uma zona por cor. Os seis níveis de Price / SMA 200W são critérios experimentais do BEC, sem validação por backtesting.

## Evidência e limites

**LTH-SOPR.** O [artigo indicado sobre os dois grupos de detentores](https://research.glassnode.com/sth-lth-sopr-mvrv/) associa valores a partir de 10× a máximos históricos de ciclo, sem especificar uma média de sete dias para esse nível. [A Coiled Spring](https://research.glassnode.com/the-week-onchain-week-42-2022/) analisa explicitamente a quebra de 0,50× na média de sete dias. A proposta usa as duas curvas existentes. Um dia a 0,45× com média a 0,70× fica sem marca verde. O indicador mede resultados de moedas gastas, pelo que a associação à valorização do BTC é indireta.

**Price / SMA 200W.** [Conviction Through Confluence](https://research.glassnode.com/the-week-onchain-week-30-2022/) associa a média à formação de fundos. Nos artigos consultados não se encontrou um múltiplo superior fixo. O [modelo técnico da Glassnode](https://studio.glassnode.com/charts/technical-pricing-models) usa 1 400 fechos diários. O [BEC](../bec/market_indicators/cycle.py) usa 200 fechos de domingo em UTC. Preservar esta diferença e evitar importar limites da média de 200 dias.

**STH-MVRV.** [The Emergence of Ordinals](https://research.glassnode.com/the-week-onchain-week-07-2023/) identifica desvios de ±20% face ao custo agregado. [Ancient Supply, Mt Gox, and US Government Coins](https://research.glassnode.com/the-week-onchain-week-18-2023/) também analisa 1,20× com média semanal. Aplicar os níveis à curva diária visível permite ver incursões breves, com mais oscilações do que na média semanal.

**Comparabilidade.** A referência da Glassnode separa os grupos aos 155 dias. As [páginas do BEC](../bec/market_indicators/cycle_pages.py) documentam 150 dias para o Bitview. Identificar a fonte dos dados e a fonte dos níveis separadamente, sem prometer coincidência das datas.

### Price / SMA 200W no Into The Cryptoverse

O [Into The Cryptoverse](https://intothecryptoverse.com/) apresenta a divisão do preço do BTC pela SMA de 200 semanas como exemplo de indicador personalizado no Workbench Pro. Benjamin Cowen remete para [Moving Averages](https://app.intothecryptoverse.com/charts/moving-averages). Não se confirmou um gráfico autónomo do rácio com zonas predefinidas. As faixas de 0 a 1 do Bitcoin Risk pertencem a outra métrica.

Na [análise de Benjamin Cowen](https://benjamincowen.com/bitcoin/200-week-moving-average), a comparação usa preços semanais. O BEC compara cada fecho diário com a última média semanal completa. Os exemplos seguintes são aproximações históricas, não limites publicados. A página consultada inclui uma atualização posterior a 12 de dezembro de 2026, pelo que se excluiu a leitura corrente.

| Observação semanal | Preço dividido pela média |
|---|---|
| Mínimos de 2015, 2018 e 2022 | 1,10×, 1,07× e 0,67× |
| Máximos de 2013, 2017, 2021 e máximo observado em 2025 | 28,3×, 14,2×, 3,9× e 2,3× |

Alargar o verde até 1,20× inclui os mínimos semanais de 2015 e 2018. A redução dos múltiplos nos máximos motiva o uso de percentis para o vermelho. Um percentil elevado também pode ocorrer num máximo local.

## Price / SMA 200W — abordagem híbrida escolhida

Usar três intensidades por cor, com o nome do nível e o respetivo limite na legenda. O vermelho exige preço acima da média. Comparar valores antes do arredondamento.

| Nível | Verde por rácio | Vermelho por percentil do rácio |
|---|---|---|
| Watch | 1,00× < rácio ≤ 1,20× | 80 ≤ percentil < 90 |
| Strong | 0,80× < rácio ≤ 1,00× | 90 ≤ percentil < 95 |
| Extreme | 0 < rácio ≤ 0,80× | 95 ≤ percentil ≤ 100 |

Reutilizar `price_to_sma_200w_percentile`, calculado sobre os quatro anos anteriores, excluindo o próprio dia e exigindo 80% de cobertura. Sem percentil válido, manter apenas os níveis verdes aplicáveis. Sem rácio válido, omitir a marca.

**Prioridade aprovada para sobreposições.** Dar prioridade ao verde até 1,20× inclusive. Assim, cada dia recebe no máximo uma marca e o vermelho só aparece acima de 1,20×. Por exemplo, no percentil 96, um rácio de 1,10× fica verde Watch e um de 1,30× fica vermelho Extreme. A 1,30× e percentil 79, a data fica neutra.

## Implementação após aprovação

1. Em [cycle_pages.py](../bec/market_indicators/cycle_pages.py), reutilizar o histórico calculado por [bitview_cycle.py](../bec/market_indicators/bitview_cycle.py) antes de aplicar o filtro de datas. Não recalcular percentis sobre o intervalo visível.
2. No STH-MVRV, usar faixas horizontais rotuladas no eixo logarítmico do indicador, como no Puell. Em LTH-SOPR e Price / SMA 200W, usar marcas verticais como no MVRV, desde a base do gráfico até ao valor da série que ativou a condição. Assim o utilizador vê a data e a curva relevante, mesmo quando o limite depende do histórico. Preservar as duas curvas de LTH-SOPR.
3. Explicar em inglês, junto de cada gráfico, a série, o nível e a interpretação de cada cor. Usar rótulos legíveis sem depender exclusivamente da cor. Manter o BTC no eixo esquerdo e omitir marcas para valores ausentes ou não positivos no eixo logarítmico.
4. Acrescentar casos aos [testes do dashboard](../tests/integration/test_market_indicators_dashboard.py). Verificar valores abaixo, iguais e acima dos limites, divergência entre diário e média, ausência de histórico e percentis indisponíveis. Confirmar que alterar o intervalo mantém a classificação de uma mesma data.

## Limites e validação

Preservar Supply Profit/Loss, MVRV, Puell, pontuações, SQLite, cache, agendador e pedidos ao Bitview. Não alterar dependências, estratégias ou execução de ordens. Sem acesso a credenciais ou produção, push, merge ou deployment. Documentar qualquer vulnerabilidade encontrada e justificar tecnicamente qualquer adiamento.

Após aprovação, executar em ambiente local isolado com dados de teste:

```bash
.venv/bin/python -m pytest -q tests/integration/test_market_indicators_dashboard.py tests/unit/test_bitcoin_cycle.py tests/unit/test_bitview_cycle.py
.venv/bin/streamlit run dashboard.py --server.port=8501
```

Inspecionar as três páginas com `all` e `30d`, preço oculto e visível, escala linear e logarítmica do BTC. Confirmar que as marcas coincidem com as datas e valores esperados, que os rótulos não tapam as curvas e que as três páginas de referência se mantêm iguais.

## Verificação após implementação

Os 27 testes indicados passaram. No Chrome, uma instância isolada do Streamlit na porta 8567 apresentou os três gráficos com dados de teste do Bitview em `all` e `30d`, incluindo a mudança de escala e a ocultação do preço. Os rótulos do STH-MVRV ficaram acima das faixas. Também foram verificados MVRV e Puell em `all`. O Supply Profit/Loss foi coberto no resumo pelos testes de integração, sem inspeção visual da página individual.
