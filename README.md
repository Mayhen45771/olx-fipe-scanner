# OLX x FIPE — coletor nacional resiliente

Varre carros no OLX por **menor preço** e **anunciante particular**, casa com a
**FIPE** (cache mensal) e ranqueia por desvio (gap vs FIPE e vs mediana de mercado),
penalizando desconto EXTREMO (sinal de problema, não de oportunidade).

## Rodar local
```
pip install -r requirements.txt
python olx_fipe_pipeline.py --selftest                 # valida a lógica (sem rede)
python olx_fipe_pipeline.py --scope jp_recife --max-pages 3 --dry-fipe   # calibrar coleta
python olx_fipe_pipeline.py --scope jp_recife           # JP + Grande Recife, com FIPE
python olx_fipe_pipeline.py --scope brasil              # nacional (fragmentado por UF/marca)
```
Saída: `olx_fipe.db` (SQLite, com histórico de preço) + `olx_fipe_ranked.csv/.parquet`.

## GitHub Actions
`.github/workflows/scrape.yml` roda **um job por UF** (matrix, paralelo, dentro do
limite de 6h), sobe cada shard como artifact, e um job `merge` junta tudo, recalcula
score global e **commita** `data/olx_fipe_ranked.csv/.parquet` + o `.db` mestre.
Dispare manual em **Actions > OLX x FIPE scan > Run workflow**.

> **O cron semanal está desligado de propósito.** Ligado, o scan nacional
> dispararia sozinho na segunda seguinte com os parâmetros de URL ainda por
> confirmar — 27 UFs × 100 páginas gastando Actions em cima de dado possivelmente
> errado. Faça a calibração abaixo e só então descomente o bloco `schedule:`
> no workflow. Por isso o `max_pages` do disparo manual vem com default `3`:
> suba para `100` quando o CSV de calibração estiver limpo.

## AJUSTES obrigatórios na 1ª execução (marcados no código com `# >>> AJUSTE`)
- `PARAM_SORT_LOWEST` / `PARAM_ONLY_PRIVATE`: confirme copiando a URL no navegador
  após clicar "Menor Preço" e marcar "Particular". Se estiverem errados você recebe
  loja no meio do ranking.
- `FIPE_API_BASE`: endpoint da API FIPE pode mudar.
- Comece com `--max-pages 3` e cheque o CSV antes de soltar 100 páginas × 27 UFs.

## Honestidade
Não é "sem falha": scraping depende de coisas fora do seu controle. O código isola
cada fragmento, tenta de novo, salva progresso (checkpoint) e segue. Revise sempre as
linhas `fipe_confidence='ambiguo'` — o casamento versão→FIPE é o elo frágil.
