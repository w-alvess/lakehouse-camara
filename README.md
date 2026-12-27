# Lakehouse Câmara dos Deputados: cota parlamentar (CEAP) 2023–2026

Pipeline em arquitetura medalhão (landing → bronze → silver → gold) no Databricks, orquestrada por um Job declarado em Databricks Asset Bundle. Os dados vêm da API de Dados Abertos da Câmara dos Deputados.

## 1. API e pergunta de negócio

| | |
|---|---|
| **API** | [Dados Abertos da Câmara v2](https://dadosabertos.camara.leg.br/swagger/api.html): `GET /deputados` e `GET /deputados/{id}/despesas?ano=` |
| **Autenticação** | Nenhuma (API pública, sem chave) |
| **Fatia (parâmetro)** | `ano`: o Job itera sobre `["2023", "2024", "2025", "2026"]` |
| **Pergunta de negócio** | Como o gasto da cota parlamentar se distribui entre partidos e UFs, e quais categorias concentram esse gasto ao longo do mandato? |

As duas tabelas Gold respondem cada uma a uma parte da pergunta:

| Tabela | Pergunta |
|---|---|
| `camara.gold.gastos_partido_uf` | Quanto cada partido e UF gastou por ano, e qual o ticket médio por despesa? |
| `camara.gold.ranking_categorias_despesa` | Quais categorias concentram o gasto, mês a mês (com a posição no ranking do mês)? |

## 2. Desenho das camadas

```mermaid
flowchart LR
    API["API Câmara<br/>/deputados/{id}/despesas"] -->|01_extract<br/>paginação + x-total-count| L[("Volume<br/>camara.bronze.landing<br/>ano_YYYY/*.json")]
    L -->|02_bronze<br/>Auto Loader| B["camara.bronze<br/>despesas_YYYY_raw"]
    B -->|03_silver<br/>contrato + DQ + MERGE| S["camara.silver<br/>despesas_parlamentares"]
    S -->|04_gold<br/>CREATE OR REPLACE| G1["camara.gold<br/>gastos_partido_uf"]
    S --> G2["camara.gold<br/>ranking_categorias_despesa"]
```

| Camada | Notebook | O que garante | Conferência |
|---|---|---|---|
| Landing | [01_extract](src/01_extract.ipynb) | Um JSON por execução em `ano_<ano>/`, com o snapshot completo da fatia | `x-total-count` da API = baixado = gravado |
| Bronze | [02_bronze](src/02_bronze.ipynb) | Um notebook para todas as fatias; pasta, checkpoint e tabela vêm do widget `ano`; histórico de todos os snapshots | todo arquivo da landing está na tabela; linhas do último snapshot iguais; `_rescued_data` vazio |
| Silver | [03_silver](src/03_silver.ipynb) | Contrato explícito, tipos, 5 regras de qualidade, `MERGE` idempotente | snapshot = Silver + removidas; 2º `MERGE` = 0 linhas |
| Gold | [04_gold](src/04_gold.ipynb) | Duas tabelas reconstruídas a cada execução | soma e contagem iguais às da Silver |

### Orquestração ([resources/camara_job.yml](resources/camara_job.yml))

- Parâmetro do Job `anos_mandato` → `for_each_task` → parâmetro da task `ano` (`{{input}}`).
- `depends_on` em cadeia: `extract_anos → bronze_anos → silver_anos → gold_agregacoes`.
- A extração roda no máximo 2 anos em paralelo, para não sobrecarregar a API. A Bronze roda 4 em paralelo. A Silver roda com `concurrency: 1` porque todos os anos escrevem na mesma tabela Delta.

## 3. Decisões

### Escopo
**30 deputados em exercício, os primeiros em ordem alfabética** (`ordenarPor=nome`, lista determinística). Um ano rende cerca de 13 mil despesas, o que cabe na cota do workspace. A Câmara inteira (513 deputados) daria quase 1 milhão de linhas na legislatura. **As respostas da Gold valem para esse grupo, não para a Câmara toda.** Para ampliar, basta mudar `QTD_DEPUTADOS` no notebook de extração.

### Grão
Uma linha por despesa: um item de documento de um deputado num mês de competência.

### Chave
A API não tem um id estável para a despesa. Testei as chaves candidatas no dado de 2024 (30 deputados, 12.883 linhas):

| Chave candidata | Colisões |
|---|---|
| `codDocumento` | 963 (vem `"0"` em toda a TELEFONIA) |
| deputado + `codDocumento` + parcela | 935 (um documento de passagem aérea tem vários bilhetes) |
| deputado + ano + mês + `codDocumento` + `numDocumento` + parcela + tipo + fornecedor | 335 |
| **a anterior + valor líquido** | **1 (uma linha 100% idêntica: duplicata real)** |

`id_despesa` é o SHA-256 da última combinação. A limitação: se a Câmara corrigir o valor de uma despesa, a correção entra como linha nova, e não como atualização.

### Versão
`versao` = `ingestion_timestamp` do snapshot na Bronze. O `MERGE` só atualiza quando `s.versao > t.versao` **e** `s.hash_conteudo <> t.hash_conteudo`. O hash cobre os atributos fora da chave: partido, UF, data, fornecedor, valor do documento e glosa. Assim, um snapshot novo com o mesmo conteúdo não reescreve nada, e uma troca de partido ou uma glosa revisada atualiza a linha.

### Sinal dos valores
Esta decisão saiu do dado, não de palpite:
- `|valorLiquido| = valorDocumento − valorGlosa` em 12.866 das 12.883 linhas de 2024.
- O `valorLiquido` vem **negativo em todas as categorias, menos PASSAGEM AÉREA**. O sinal dele é só convenção da API.
- O `valorDocumento` só é negativo em **528 linhas, todas de PASSAGEM AÉREA**. São créditos: bilhete cancelado ou reembolsado.

Por isso `valor_liquido = |valorLiquido|` com o sinal do `valorDocumento`. Um `abs()` em tudo transformaria crédito em gasto: na amostra de 2024, isso daria R$ 14,57 mi em vez de R$ 13,41 mi (+8,7%).

### Custo
A Bronze acumula o histórico, mas nenhuma etapa reprocessa esse histórico:
- **Bronze:** o Auto Loader lê só os arquivos novos, e a conferência relê só o JSON do snapshot mais recente.
- **Silver:** filtra a última ingestão (`ingestion_timestamp`) antes de transformar. O Delta usa as estatísticas da coluna para pular os snapshots antigos.

## 4. Data quality (Silver)

| Regra | Por que existe | Destino | Violações\* |
|---|---|---|---|
| **R1** `id_deputado`, `ano` e `mes` não nulos | Sem eles a linha não tem chave | **Job falha** | 0 |
| **R2** `id_despesa` sem repetição | Achada 1 duplicata idêntica em 2024 | **Sai** (fica 1 cópia) | 1 |
| **R3** `data_documento` preenchida | Linhas sem data, todas de TELEFONIA | **Fica com marca** `data_documento_estimada`; data = 1º dia da competência | 1.494 |
| **R4** `\|valorLiquido\| = valorDocumento − valorGlosa` | Exceções raras (ex.: líquido 0 em documento de R$ 7.000) | **Fica com marca** `valor_inconsistente`; vale o valor reembolsado | 33 |
| **R5** `data_documento` não futura | Nota de dezembro com data de janeiro seguinte é legítima; data depois de hoje não é | **Sai** | 0 |

\* Soma das 4 fatias na execução de evidência. Por ano:

| Regra | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|
| R1 | 0 | 0 | 0 | 0 |
| R2 | 0 | 1 | 0 | 0 |
| R3 | 324 | 550 | 444 | 176 |
| R4 | 8 | 17 | 7 | 1 |
| R5 | 0 | 0 | 0 | 0 |

R1 e R5 não tiveram violações. Elas continuam no pipeline como guarda: a R1 protege a chave, e a R5 pega um erro de digitação de data que o dado atual não tem, mas que uma carga futura pode trazer.

## 5. Evidências

> **Projeto de estudo.** Os números e o print abaixo são da execução de 14/12/2026, num workspace Azure Databricks do período gratuito, já encerrado. Depois dela, fiz ajustes a partir do feedback da avaliação: criação do catálogo no código, filtro da Silver pela última ingestão, conferência da Bronze sem reler o histórico e host fora do `databricks.yml`. O bundle passou no `databricks bundle validate`, mas o Job ainda não foi executado com esses ajustes.

**Conferências por camada** (execução de 14/12/2026, run `464577119214659`):

| Conferência | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|
| API (`x-total-count`) = landing (snapshot da execução) | 12.238 = 12.238 | 12.883 = 12.883 | 13.270 = 13.270 | 9.934 = 9.934 |
| landing (todos os arquivos) = Bronze | 48.952 = 48.952 | 51.532 = 51.532 | 39.810 = 39.810 | 9.934 = 9.934 |
| snapshot Bronze → Silver | 12.238 → 12.238 | 12.883 → 12.882 (−1 duplicata) | 13.270 → 13.270 | 9.934 → 9.934 |
| 1º `MERGE` (inseridas) | 12.238 | 12.882 | 13.270 | 9.934 |
| **2º `MERGE` (linhas afetadas)** | **0** | **0** | **0** | **0** |

A segunda linha é da conferência anterior da Bronze, que relia a landing inteira. A atual compara as linhas só do snapshot mais recente e checa se todos os arquivos da landing estão na tabela.

A Bronze tem mais linhas que o snapshot porque guarda o histórico: cada execução anterior do Job deixou um snapshot completo na landing. A Silver lê só o snapshot mais recente de cada ano.

**Gold x Silver:** Silver = R$ 50.577.920,25 em 48.324 despesas · Gold 1 = R$ 50.577.920,25 em 48.324 · Gold 2 = R$ 50.577.920,25 em 48.324.

**Onde travou:** na extração. A API da Câmara se mostrou instável com 4 anos baixados em paralelo, e a conferência contra o `x-total-count` pegou cada problema:
1. página sem o link `next`: a extração parou em 200 de 512 linhas;
2. réplicas com totais diferentes no mesmo minuto (229 x 231);
3. em 2026, páginas de 100 itens que voltavam sempre vazias ou incompletas, enquanto as mesmas linhas vinham certas em páginas de 50;
4. rajadas de `504 Gateway Timeout`.

A solução: calcular as páginas pelo `x-total-count`, baixar de novo o deputado com outro tamanho de página quando a conta não fecha, retry com espera crescente e extração com no máximo 2 anos em paralelo. Na execução de evidência, 9 deputados de 2026 precisaram dessa segunda tentativa.

**Run do Job com todas as tasks verdes:**

![Run do Job com todas as tasks verdes](docs/images/pipeline_job_verde.png)

## 6. Estrutura do repositório

```
lakehouse-camara/
├── databricks.yml            # bundle: targets dev e prod
├── resources/
│   └── camara_job.yml        # Job: parâmetros, for_each_task e depends_on
├── src/
│   ├── 01_extract.ipynb      # API → landing
│   ├── 02_bronze.ipynb       # landing → bronze (Auto Loader)
│   ├── 03_silver.ipynb       # bronze → silver (contrato, DQ, MERGE)
│   └── 04_gold.ipynb         # silver → gold
└── docs/images/
    └── pipeline_job_verde.png
```

## 7. Como executar

Pré-requisitos: workspace Databricks com Unity Catalog, permissão para criar catálogo (ou o catálogo `camara` já criado) e Databricks CLI autenticada. O host do workspace vem do perfil da CLI, não do `databricks.yml`. O notebook de extração cria o catálogo, os schemas e o volume se não existirem; se o metastore não tiver storage padrão, crie o catálogo antes ou acrescente `MANAGED LOCATION`.

```bash
git clone https://github.com/w-alvess/lakehouse-camara.git
cd lakehouse-camara
databricks auth login --host https://<seu-workspace>
databricks bundle validate
databricks bundle deploy
databricks bundle run pipeline_camara_despesas
```
