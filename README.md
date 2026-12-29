# Gestão de Backlog com IA e ML no Databricks
Demo que classifica chamados com IA, prioriza por WSJF, prevê horas com ML e gera datas de entrega previstas.

## Como rodar
1. Importe a pasta no workspace.
2. Execute `01-dados-simulados` uma vez.
3. Execute em ordem os outros notebooks.

## Regras
| Item | Regra |
|---|---|
| Escala | 1, 2, 3, 5, 8, 13, 21 |
| Negócio | valor e urgência |
| Técnica | risco/oportunidade e tamanho |
| WSJF | (valor + urgência + risco) / tamanho |
| Envelhecimento | até +50% em 90 dias |
| fast60 | fura a fila e é executado imediatamente |
| Sem avaliação | fica fora do ranking e aparece como pendência |
| Capacidade | 8h por dia útil x número de pessoas |
