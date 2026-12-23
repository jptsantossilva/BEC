# Market Analysis — Dashboard e leitura do risco on-chain

O Dashboard deve permitir perceber rapidamente quanto vale o BTC, onde está o risco macro e quais os indicadores que divergem. A página Macro On-Chain Risk mantém a evolução histórica e explica a leitura do índice.

## Dashboard

Uma data UTC comum no cabeçalho, quatro cartões compactos e uma tabela com acesso aos gráficos. Exemplo ilustrativo para uma data com oito leituras completas.

| BTC Price | Macro On-Chain Risk | Market Valuation | Risk Alignment |
|---|---|---|---|
| $46,755 | 0.088 | Extreme Undervaluation | 7 of 8 low |
| Tendência de 30 dias | Tendência de 30 dias | Escala de 0 a 1 com marcador | 7 low · 1 neutral · 0 high |

- Usar contornos suaves, valores em destaque e minigráficos apenas no preço e no risco. Reservar verde e vermelho para os extremos, com texto legível em ambos os temas. Usar azul ou violeta para tendências. Adaptar os cartões à largura disponível.
- **On-Chain Metrics** mostra os oito componentes do índice, com nome clicável, valor e unidade, risco individual entre 0 e 1 e classificação textual. Um acesso direto abre o gráfico macro. Pesos e contribuições ficam na página de detalhe.
- **Other indicators** reúne STH-MVRV e Price / SMA 200W. **Supply signals** conserva os sinais Top e Bottom com a respetiva data. Manter estas secções recolhidas, com contagem de sinais ativos no título. Supply in Profit entra uma só vez na tabela principal.
- Novas categorias poderão usar a mesma estrutura quando tiverem dados. Nesta versão só se apresenta a categoria on-chain. A navegação lateral mantém as rotas atuais.

## Macro On-Chain Risk

Manter o valor, a classificação, os controlos e o gráfico. Logo abaixo, antes da tabela de contribuições, colocar **How to read risk levels** num `st.expander` fechado por defeito. Mover para lá a explicação atualmente no rodapé. Destacar a linha da última leitura completa e manter uma única nota sobre a metodologia.

| Macro risk | Level | How to read it |
|---|---|---|
| 0.00 ≤ R < 0.10 | Extreme Undervaluation | The combined reading is near the low end of the historical scale. |
| 0.10 ≤ R < 0.20 | Strong Undervaluation | Low readings carry substantial weight across the index. |
| 0.20 ≤ R < 0.30 | Undervaluation | The balance of readings leans low. |
| 0.30 ≤ R < 0.70 | Neutral | Check the components for opposing readings that offset each other. |
| 0.70 ≤ R < 0.80 | Overvaluation | The balance of readings leans high. |
| 0.80 ≤ R < 0.90 | Strong Overvaluation | Elevated readings carry substantial weight across the index. |
| 0.90 ≤ R ≤ 1.00 | Extreme Overvaluation | The combined reading is near the high end of the historical scale. |

Gerar limites e nomes a partir de [ZONES](../bec/market_indicators/macro_risk.py). Usar o valor integral para classificar e mostrar precisão adicional junto de um limite se o arredondamento criar ambiguidade. A nota explica que o BEC pondera oito percentis dos quatro anos anteriores e que o valor mede posição histórica relativa.

O [artigo de Benjamin Cowen](https://benjamincowen.com/bitcoin/risk-metric) atribui os cortes 0,20 e 0,80 ao Price Risk. Aproveitar o formato de consulta rápida e aplicar os sete níveis do modelo on-chain do BEC. A referência visual inclui as capturas fornecidas e a [apresentação oficial do Streamlit](https://streamlit.io/dashboards). A [demo interativa](https://advanced-dashboard-demo.streamlit.app/) ficou inacessível durante a consulta.

## Risk Alignment com os percentis existentes

Usar [component_ranks](../bec/market_indicators/macro_risk.py) e dividir cada percentil por 100. Classificar as oito leituras e o risco macro antes de arredondar. A tabela e o cartão usam os mesmos três grupos, correspondentes às faixas do gráfico.

| Grupo | Intervalo | Níveis macro abrangidos |
|---|---|---|
| Low | 0 ≤ R < 0,30 | Três níveis de subvalorização |
| Neutral | 0,30 ≤ R < 0,70 | Neutral |
| High | 0,70 ≤ R ≤ 1 | Três níveis de sobrevalorização |

O cartão conta quantos dos oito indicadores estão no grupo do índice ponderado. Cada indicador conta uma vez. Por exemplo, com índice 0,45 e três leituras baixas, duas neutras e três altas, o cartão mostra **2 of 8 neutral**. A distribuição mostra a divergência mesmo quando há empate. A ajuda explica que os componentes podem estar correlacionados.

## Implementação

1. Partilhar a seleção da última data completa entre [Dashboard](../pages/market_indicators_dashboard.py) e [página macro](../bec/market_indicators/macro_page.py). Usar o mesmo dia para preço, risco, classificação, contagem e tabela. Se ontem estiver incompleto, identificar o atraso e as fontes em falta. Sem dia completo, apresentar disponibilidade por indicador, datas e o carregamento manual existente. Omitir a contagem até haver oito leituras válidas.
2. Construir o resumo com componentes nativos do Streamlit instalado, incluindo `st.metric` com contorno e minigráfico. Reutilizar os dados locais, cache e rotas de [cycle_pages.py](../bec/market_indicators/cycle_pages.py). Manter os textos da aplicação em inglês. Preservar os pesos, os cálculos de risco, os gráficos individuais e as permissões. O âmbito limita-se à apresentação e à contagem escolhida, sem alterações a trading, SQLite, agendador ou dependências.
3. Integrar o guia recolhido e eliminar texto repetido. Confirmar que abrir o guia mantém o intervalo, a escala e a visibilidade do BTC.
4. Verificar os limites exatos, empates, divergências, atrasos, histórico vazio e ligações. Comparar as duas páginas na mesma data. Validar visualmente em desktop e telemóvel, nos temas claro e escuro, sem corte de valores ou sobreposição de rótulos. A navegação e os expansores devem funcionar sem novos pedidos ao Bitview.

## Validação

Em ambiente isolado, executar os testes focados e inspecionar as duas páginas no browser.

```bash
.venv/bin/python -m pytest -q tests/unit/test_macro_risk.py tests/integration/test_market_indicators_dashboard.py
.venv/bin/streamlit run dashboard.py --server.address=127.0.0.1 --server.port=8567
```

Plano aprovado e implementado. Passaram os 22 testes focados. As duas páginas foram verificadas no Chrome com dados locais isolados, em temas claro e escuro, incluindo uma largura de 390 px.
