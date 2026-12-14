# 🏛️ Lakehouse Câmara dos Deputados (2023–2026) — Arquitetura Medalhão \& FinOps

# 

# 

# 

# 

# 

# Pipeline de Engenharia de Dados ponta a ponta desenvolvida no Azure Databricks para ingestão, padronização, auditoria de qualidade e modelagem analítica das despesas da Cota para o Exercício da Atividade Parlamentar (CEAP) da 57ª Legislatura (2023–2026).

# 

# 📌 1. Visão Geral e Fonte de Dados

# 

# • Fonte Oficial: API de Dados Abertos da Câmara dos Deputados (v2) — Endpoint /api/v2/deputados/{id}/despesas.

# • Autenticação: API pública (sem necessidade de API Key ou credenciais secretas).

# • Fatia de Parametrização: ano (iterado dinamicamente sobre a lista \["2023", "2024", "2025", "2026"]).

# • Catálogo Unity Catalog: camara (bronze, silver, gold + Volume gerenciado camara.bronze.landing).

# 

# 🏗️ 2. Arquitetura do Lakehouse e Orquestração (for\_each\_task)

# 

# O projeto segue a Arquitetura Medalhão orquestrada via Databricks Asset Bundles (DABs) com iteração dinâmica (for\_each\_task), evitando repetição de código no YAML e garantindo paralelismo controlado.

# Mostrar código

# Baixar SVG do diagrama

# 

# 💰 3. Estratégia de Otimização de Custos (FinOps / Carga Incremental)

# 

# Para evitar reprocessamentos completos do histórico a cada execução da pipeline e reduzir consumo de computação (DBUs) e tráfego de rede:

# 1\. Extração Incremental (01\_extract — Padrão Watermark): Antes de requisitar dados à API, o notebook consulta os codDocumento já persistidos na tabela Bronze correspondente ao ano. Apenas documentos inéditos são gravados na camada Landing; se não houver novidades, a tarefa encerra imediatamente sem gerar arquivos vazios.

# 2\. Ingestão Incremental (02\_bronze — Auto Loader): Utiliza spark.readStream.format("cloudFiles") com checkpointLocation dedicado por ano e .trigger(availableNow=True). O Auto Loader rastreia os arquivos já ingeridos e processa exclusivamente os novos JSONs depositados no Volume.

# 3\. Transformação Incremental (03\_silver — Filtro de Lote + MERGE): Lê apenas os registros da última data de ingestão (ingestion\_date == max(ingestion\_date)) antes de aplicar o MERGE INTO na Silver.

# 

# 📊 4. Perguntas de Negócio (Camada Gold)

# 

# As tabelas analíticas da camada Gold respondem a duas perguntas centrais de negócio e passam por auditoria financeira automática contra a camada Silver:

# 

# Tabela Gold	Pergunta de Negócio Respondida	Métricas Principais

# camara.gold.gastos\_partido\_uf

# &#x09;Qual o total gasto, o ticket médio e o volume de despesas por partido político e UF ao longo do mandato (2023–2026)?	qtd\_deputados\_ativos, qtd\_despesas, total\_valor\_bruto\_brl, total\_valor\_glosa\_brl, total\_valor\_liquido\_brl, ticket\_medio\_despesa\_brl

# camara.gold.ranking\_categorias\_despesa

# &#x09;Quais categorias da cota parlamentar concentram os maiores gastos por ano e mês?	qtd\_despesas, total\_valor\_liquido\_brl, media\_por\_despesa\_brl, maior\_despesa\_brl

# 

# 

# 🛡️ 5. Contrato de Dados, Idempotência e Qualidade (Camada Silver)

# 

# 

# Contrato da Tabela camara.silver.despesas\_parlamentares

# 

# • Grão: 1 registro único por despesa parlamentar (id\_despesa).

# • Chave Primária Determinística (id\_despesa): Na API da Câmara, bilhetes aéreos e faturas de telefonia retornam codDocumento = 0 ou nulo. Para garantir unicidade sem perder dados válidos, foi gerada uma chave SHA-256 composta por: id\_deputado | ano | mes | cod\_documento | num\_documento | parcela | tipo\_despesa | cnpj\_cpf\_fornecedor | valor\_liquido.

# • Critério de Versão \& Idempotência: O comando MERGE INTO atualiza registros apenas quando source.data\_ingestao > target.data\_ingestao. Em testes de reexecução consecutiva do mesmo lote, o MERGE registrou 0 linhas afetadas, 0 atualizadas e 0 inseridas.

# 

# Descobertas no Dado Real \& 3 Regras de Data Quality

# 

# Durante a análise exploratória dos dados reais da API, identificou-se que despesas efetivadas são retornadas com sinal negativo no campo valorLiquido (representando saída de caixa) e que parte dos bilhetes aéreos não possui dataDocumento preenchida.

# 1\. Normalização de Escopo: Valores negativos em valorLiquido foram normalizados com abs() para refletir o desembolso efetivo, e datas ausentes receberam o 1º dia do mês/ano de competência (make\_date(ano, mes, 1)).

# 2\. Regra 1 — Unicidade: Deduplicação por id\_despesa via Window (row\_number()) mantendo o registro de ingestão mais recente.

# 3\. Regra 2 — Consistência Temporal: Descarte de registros com data\_documento nula, futura (> current\_date()) ou anterior ao início da 57ª Legislatura (< 2023-01-01).

# 4\. Regra 3 — Integridade Financeira: Descarte de registros com valor\_liquido nulo, igual a zero (<= 0) ou superior ao valor bruto do documento (valor\_liquido > valor\_documento).

# 

# ✅ 6. Conferências e Auditoria de Dados

# 

# Cada etapa executa asserções automáticas (assert) que interrompem a pipeline caso haja qualquer divergência entre camadas:

# • API ➡️ Landing (01\_extract): Contagem exata de registros retornados pelo JSON da API validada contra o arquivo salvo no Volume (total\_novos == total\_landing).

# • Landing ➡️ Bronze (02\_bronze): Contagem total de registros nos arquivos JSON validada contra a tabela Delta correspondente (total\_landing == total\_bronze).

# • Silver ➡️ Gold (04\_gold): Reconciliação financeira até os centavos entre a tabela Silver e as duas tabelas Gold:

# &#x09;• Total Valor Líquido Silver: R$ 11.918.369,09

# &#x09;• Total Gold 1 (gastos\_partido\_uf): R$ 11.918.369,09

# &#x09;• Total Gold 2 (ranking\_categorias\_despesa): R$ 11.918.369,09

# 

# 📂 7. Estrutura do Repositório

# 

# Mostrar código

# Baixar SVG do diagrama

# 

# 🚀 8. Como Reproduzir e Executar

# 

# 

# Pré-requisitos

# 

# • Workspace Azure Databricks com Unity Catalog habilitado.

# • Databricks CLI instalado e autenticado (databricks auth login).

# 

# Passo a Passo

# 

# 1\. Clone o repositório:bash

# git clone https://github.com/w-alvess/lakehouse-camara.git

# cd lakehouse-camara

# Use o código com cuidado.

# 2\. Valide e implante o Bundle no ambiente dev:bash

# databricks bundle validate

# databricks bundle deploy

# Use o código com cuidado.

# 3\. Execute o Workflow completo (extract -> bronze -> silver -> gold):bash

# databricks bundle run pipeline\_camara\_despesas

# Use o código com cuidado.

# 

# 📸 9. Evidências de Execução

# 

# (Dica: salve seus prints na pasta docs/images/ do repositório com os nomes abaixo para que apareçam automaticamente aqui no GitHub)

# 

# Grafo da Pipeline Orquestrada (for\_each\_task 100% Verde)

# 

# 

# Comprovação de Idempotência (Segundo MERGE com 0 linhas afetadas)

