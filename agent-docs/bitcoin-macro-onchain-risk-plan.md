# BEC — Quatro indicadores e Macro On-Chain Risk

**Plano aprovado e implementado.** Acrescentar ao Market Analysis quatro gráficos individuais e uma página que explique o risco macro diário do Bitcoin numa escala de 0 a 1. O utilizador poderá consultar a data, os valores, os pesos e a contribuição de cada indicador. O índice mede a posição histórica relativa do mercado. Não estima a probabilidade de queda.

## 1. Resultado esperado

| Nova página | Série diária do [Bitview](https://bitview.space/api/series) | Valor usado no risco | Eixo do indicador |
|---|---|---|---|
| MVRV Z-Score | `mvrv_z` (Float) | Z-Score original, incluindo negativos | Linear, referência em zero |
| RHODL Ratio | `rhodl_ratio` (Ratio) | Rácio original, sem suavização adicional | Logarítmico |
| Terminal Price | `terminal_price` (Dollars) | Fecho BTC/USD dividido pelo Terminal Price | Rácio logarítmico, referência em 1× |
| MCTC | `market_cap` e `thermo_cap` (Dollars) | Market Cap dividido por Thermocap | Logarítmico |

Na página Terminal Price, mostrar também o preço de referência em USD no eixo do BTC. O controlo BTC price oculta a cotação de mercado, mantendo o rácio e a referência identificados. Em MCTC, usar a capitalização de todo o mercado. A variante de mineradores mCTC fica de fora.

Os nomes e tipos provêm da [amostra pública consultada anteriormente](https://bitview.space/api/series/bulk?series=mvrv_z,rhodl_ratio,terminal_price,market_cap,thermo_cap&index=day1&start=2025-01-01&end=2025-01-03). Dois dias confirmam o formato, mas não garantem cobertura histórica. Verificar a série completa após aprovação.

## 2. Modelo proposto para os oito indicadores

| Componente | Dado antes da normalização | Peso |
|---|---|---:|
| MVRV Ratio | Rácio diário | 10% |
| MVRV Z-Score | Z-Score diário | 15% |
| Puell Multiple | Múltiplo diário | 15% |
| MCTC | Market Cap / Thermocap | 10% |
| RHODL Ratio | Rácio diário | 15% |
| LTH-SOPR | Média simples de sete dias consecutivos | 10% |
| Supply Profit/Loss | Percentagem da oferta em lucro, contada uma vez | 10% |
| Terminal Price Ratio | BTC/USD / Terminal Price | 15% |
| **Total** | **Oito componentes** | **100%** |

**Normalização.** Reutilizar [historical_percentile](../bec/market_indicators/cycle.py) sobre cada série completa antes de filtrar o gráfico. Para cada dia UTC fechado, comparar com os quatro anos anteriores, excluindo o próprio dia, com cobertura mínima de 80% dos dias e meio peso para empates. Dividir o percentil por 100. Em todos os componentes, um valor mais alto aumenta a pontuação. Usar os percentis já calculados quando existirem.

**Agregação.** Para cada data, somar os oito produtos de peso decimal por percentil normalizado. Exemplo: Z-Score no percentil 80 contribui com 0,15 × 0,80 = 0,12. Se todos estiverem no percentil 50, o resultado é 0,50. Não aplicar outra normalização ou média ao agregado. Arredondar só para apresentação.

**Datas e falhas.** Alinhar por dia UTC, com uma linha por dia. Calcular apenas com oito componentes válidos na mesma data. Um valor ausente, infinito ou um denominador não positivo invalida a respetiva observação. Não preencher lacunas com o último valor, misturar datas ou redistribuir pesos. Mostrar interrupções na curva. Se ontem estiver incompleto, indicar os componentes em falta e a data do último resultado completo. Sem resultado válido, mostrar a cobertura e distinguir falta de dados de histórico ainda insuficiente.

**Interpretação experimental do BEC.** Os pesos e as zonas abaixo são hipóteses para validação. A imagem do ITC identifica opções visíveis, sem revelar a fórmula proprietária. MVRV e MVRV Z-Score partilham informação e representam juntos 25% do índice. Avaliar essa concentração antes de rever pesos.

| Intervalo do risco R | Rótulo na aplicação |
|---|---|
| 0 ≤ R < 0,10 | Extreme Undervaluation |
| 0,10 ≤ R < 0,20 | Strong Undervaluation |
| 0,20 ≤ R < 0,30 | Undervaluation |
| 0,30 ≤ R < 0,70 | Neutral |
| 0,70 ≤ R < 0,80 | Overvaluation |
| 0,80 ≤ R < 0,90 | Strong Overvaluation |
| 0,90 ≤ R ≤ 1 | Extreme Overvaluation |

## 3. Implementação por etapas

### A. Guardar as cinco séries sem repetir downloads

O [armazenamento atual](../bec/utils/database.py) avança pela última data de `Onchain_Btc_Cycle_History` e ignora inserções em datas existentes. Acrescentar colunas diretamente deixaria as datas antigas por preencher. A proposta é manter uma segunda tabela diária com progresso independente.

1. Criar `Onchain_Btc_Macro_History` com `date` como chave primária UTC, as cinco séries brutas anuláveis e `retrieved_at` em UTC. Usar a próxima migração aditiva disponível, atualmente 15, no [registo](../bec/db/migrations/registry.py). Manter a migração 14 imutável. Incluir a nova tabela na inicialização de bases novas segundo o [guia de migrações](database-migrations.md).
2. Em [bitview_cycle.py](../bec/market_indicators/bitview_cycle.py), reutilizar o pedido em lote com `date`, dividindo o histórico em intervalos limitados para respeitar o limite de peso. Validar nomes pedidos, ordem, tipos, índice diário, limites, comprimentos e datas contínuas. O filtro atual elimina negativos e pressupõe `Multiple` para os rácios. Aplicar regras por série e preservar zeros e negativos válidos do Z-Score.
3. Manter `btc_cycle_indicators_1d` e [update_bitcoin_cycle.py](../update_bitcoin_cycle.py). Atualizar separadamente os dois conjuntos, mesmo se o original já estiver em dia. Na primeira execução transferir apenas o histórico em falta de cada conjunto. Depois pedir só dias fechados em falta. Gravar por lote validado em transação curta, sem rede durante a escrita. Em caso de interrupção retomar no primeiro lote pendente. Evitar duplicados em execuções concorrentes.
4. Distinguir datas ausentes de valores nulos legítimos no início das séries. Detetar lacunas internas de calendário e pedir apenas os intervalos em falta. Se uma série recente vier incompleta, sinalizar a falha e permitir nova tentativa limitada para esse intervalo, preservando valores válidos. Em erro HTTP, 429 ou resposta inválida, conservar o histórico, reportar a origem da falha e permitir a atualização independente das outras fontes.
5. Reutilizar [load_cached_supply_profit_loss](../bec/market_indicators/supply_profit_loss.py) para ler `percent_supply_in_profit` em 0–100. Manter o job de Supply independente. Se faltar histórico, o botão manual pode chamar apenas a função de atualização de dados de Supply, sem executar o job que também envia alertas. Verificar o início efetivo da série, pois avançar pela última data não recupera um histórico inicial truncado.

**Aceitação.** Numa instalação com os cinco indicadores antigos atualizados, a primeira sincronização obtém apenas os novos dados necessários. Repetir a execução no mesmo dia não gera pedidos adicionais para conjuntos completos. Uma falha da nova fonte deixa as páginas existentes utilizáveis.

### B. Calcular e apresentar os quatro indicadores

1. Separar os cálculos puros da leitura SQLite. Calcular os dois rácios derivados, percentis e contribuições em memória. Guardar apenas observações brutas. Manter as datas existentes ao juntar os históricos, mesmo quando o novo conjunto estiver vazio.
2. Acrescentar as quatro entradas a `CYCLE_INDICATORS` em [cycle_pages.py](../bec/market_indicators/cycle_pages.py). Reutilizar a navegação de [bec/dashboard.py](../bec/dashboard.py) e as permissões de Market Analysis. Adaptar os eixos, as unidades e as referências por indicador. O gráfico atual elimina valores não positivos e força uma referência em 1×. Verificar explicitamente a apresentação do Z-Score abaixo de zero.
3. Manter `all` por defeito, intervalos 30/90/180/365 dias, BTC visível e logarítmico por defeito. Incluir fórmula, interpretação, fonte, data e percentil. Usar inglês na interface. Reservar as sete zonas para o índice agregado até validar limites específicos dos quatro indicadores.
4. Atualizar o [resumo](../pages/market_indicators_dashboard.py) para nove indicadores de ciclo, além de Supply. Substituir a unidade universal × por formatação adequada a cada série. Preservar os gráficos existentes. Adaptar o botão de carregamento inicial para reconhecer uma tabela nova vazia mesmo com a antiga preenchida. Manter a cache de 15 minutos e invalidar as leituras relevantes após atualização manual. Abrir páginas ou mudar filtros não inicia pedidos externos.

**Aceitação.** Conferir os quatro valores numa data comum com os dados brutos. Verificar zeros, extremos negativos, lacunas, escalas e navegação sem acesso à rede.

### C. Construir a página Macro On-Chain Risk

1. Centralizar pesos, nomes e limites numa configuração fixa e o cálculo numa função pura em `bec/market_indicators/macro_risk.py`. Verificar oito chaves únicas e pesos positivos com soma 1. Usar explicitamente os oito componentes, sem agregar automaticamente todas as entradas do menu.
2. Registar uma página própria em `/bitcoin_macro_onchain_risk`, junto ao Dashboard. Mostrar o último risco completo, classificação, data UTC e estado dos dados. Sobrepor BTC/USD à esquerda e risco linear de 0 a 1 à direita, com faixas verdes e vermelhas rotuladas e centro neutro.
3. Apresentar uma tabela dos oito valores na data do índice com percentil, peso e contribuição. No Dashboard mostrar só o resumo e acesso à página. Evitar controlos de pesos, persistência de preferências e novos jobs nesta versão.

**Aceitação.** A soma das contribuições sem arredondamento coincide com o gráfico. A classificação de uma data mantém-se ao alterar o intervalo ou acrescentar observações futuras.

### D. Verificar o comportamento histórico

Com dados públicos armazenados em ambiente isolado, documentar o primeiro dia calculável, a cobertura por ano, os dias por zona e os períodos sem pontuação. Comparar leituras em máximos e mínimos de ciclos completos com cobertura disponível. Medir a correlação dos percentis, sobretudo entre os dois MVRV, e comparar o resultado com pesos iguais. Verificar se a média ponderada raramente alcança os extremos.

Manter a última janela temporal separada de qualquer ajuste exploratório. Reportar divergências, escassez de ciclos e possíveis revisões do histórico pelo fornecedor. Não afinar retroativamente os cortes para acertar em máximos ou mínimos. Qualquer revisão do modelo exige proposta separada.

## 4. Segurança, testes e entrega

- Preservar STH-MVRV e Price / SMA 200W como páginas independentes. Excluir ambos do agregado, assim como Transaction Fees e mCTC.
- Sem alterações a trading, ordens, estratégias, alertas, credenciais, dependências ou produção. Sem push, merge ou deployment. Não ignorar vulnerabilidades detetadas sem justificação técnica documentada.
- Executar testes com SQLite temporário, Bitview simulado e notificações isoladas. A importação da camada de dados pode inicializar a base local. Usar diretório de trabalho descartável. Testar migração de uma base v14, instalação nova, repetição, falha e recuperação, dry-run sem alterações e restauro de backup em cópias de teste.
- Cobrir limites exatos das zonas, pesos, empates, janela mínima, ausência de um componente, séries desalinhadas, Z-Score negativo, divisão por zero, erros de rede, retoma e independência da ordem dos jobs. Verificar no browser os cinco novos gráficos e a regressão das páginas atuais.
- Se a nova funcionalidade falhar, reverter apenas as alterações da implementação, preservando a tabela aditiva e os dados. Confirmar compatibilidade do registo de migrações antes de executar uma versão anterior. Se necessário, restaurar a cópia prévia segundo o guia de migrações.

Comandos de referência para uma cópia isolada do projeto.

```bash
.venv/bin/python -m pytest -q tests/unit/test_bitcoin_cycle.py tests/unit/test_bitview_cycle.py tests/unit/test_macro_risk.py tests/unit/test_supply_profit_loss.py tests/unit/test_supply_profit_loss_bitview.py tests/unit/test_migrations.py tests/integration/test_market_indicators_dashboard.py
.venv/bin/python -m streamlit run dashboard.py --server.address=127.0.0.1 --server.port=8567
```

## 5. Resultados da validação

A amostra pública Bitview foi carregada em SQLite temporário, com corte em 11 de dezembro de 2026 UTC. A série RHODL começa em 16 de agosto de 2011. A cobertura mínima de 80% da janela de quatro anos permite a primeira pontuação em 28 de outubro de 2014. Há 4 428 observações consecutivas, com 65 dias em 2014, todos os dias de 2015 a 2025 e 345 dias em 2026. Não se calculou uma pontuação para o período inicial incompleto.

| Zona | Até 31/12/2024 | 01/01/2025 a 11/12/2026 |
|---|---:|---:|
| Extreme Undervaluation | 221 | 14 |
| Strong Undervaluation | 421 | 44 |
| Undervaluation | 296 | 129 |
| Neutral | 1 907 | 345 |
| Overvaluation | 359 | 130 |
| Strong Overvaluation | 327 | 48 |
| Extreme Overvaluation | 187 | 0 |
| **Dias completos** | **3 718** | **710** |

Nos máximos anuais do fecho BTC/USD de 2017, 2021 e 2025, o índice foi 0,9963, 0,8412 e 0,7727. Nos mínimos anuais de 2018 e 2022, foi 0,0861 e 0,0751. A última janela atingiu no máximo 0,8642. Um máximo de preço pode ocorrer sem atingir a zona vermelha extrema.

A correlação de Pearson dos percentis MVRV e MVRV Z-Score foi 0,9953 na primeira janela e 0,9970 na segunda. A diferença absoluta média do índice face a pesos iguais foi de 0,0053 e 0,0051, respetivamente. Mantiveram-se os pesos e limites aprovados. As séries são fortemente dependentes e podem sofrer revisões. Esta comparação descritiva não valida capacidade de previsão nem representa um teste de rentabilidade.

**Verificações.** Os testes de ciclo, Bitview, Macro Risk, Supply, migrações, esquema, configuração da base e dashboard foram executados com bases temporárias. O Chrome abriu as cinco novas páginas numa instância Streamlit isolada, com histórico completo, 30 dias, escala linear e logarítmica e preço oculto. Foram também verificados os cinco gráficos de ciclo anteriores. Sem execução do agendador de trading, acesso a contas ou aplicação da migração à base de trabalho.
