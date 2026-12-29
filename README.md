# Lakehouse CVM no Azure Databricks

Pipeline de dados de ponta a ponta sobre os **dados abertos de companhias abertas da CVM**
(DFP anual, ITR trimestral e cadastro), em arquitetura medalhão no Azure Databricks,
com tudo definido como código e implantado por CI.

> **Status: em construção.** O job roda de ponta a ponta no Azure Databricks (serverless),
> no ambiente de desenvolvimento, com todas as DFP desde 2010. Faltam o ITR, o alvo de
> produção e a ligação com o modelo de risco.

## Por que este projeto

O modelo de [risco de distress (IFRS 9)](https://github.com/Gilsonmachado/credit-risk-survival-ifrs9)
usa as DFP da CVM de 2009 a 2024, baixadas à mão e processadas em notebooks. Este projeto
transforma essa preparação em uma plataforma: ingestão incremental e idempotente,
qualidade declarada, histórico de reapresentações, governança no Unity Catalog e
implantação automatizada. A camada ouro passa a ser a fonte de atributos do modelo.

## Arquitetura

```mermaid
flowchart LR
    CVM[(dados.cvm.gov.br<br/>DFP · ITR · cadastro)] -->|job: ingest<br/>wheel Python| L[/Volume UC<br/>landing/cvm/]
    L -->|Auto Loader| B[bronze<br/>balanco · resultado<br/>documentos · cadastro]
    B -->|expectativas +<br/>AUTO CDC tipo 1| S1[silver.demonstracoes]
    B -->|AUTO CDC tipo 2<br/>sem dados pessoais| S2[silver.companhias]
    B --> S3[silver.contas_conflitantes]
    S1 --> S3
    S1 --> G1[gold.fundamentos_anuais]
    S3 --> G1
    G1 --> G2[gold.indicadores_credito]
    S2 --> G2
    G2 --> M[modelo de risco<br/>+ MLflow]
```

Um **job** (Lakeflow Jobs) roda toda segunda-feira: a tarefa `ingerir_cvm` baixa os zips e,
se ela termina bem, a tarefa `atualizar_medalhao` atualiza o pipeline (Lakeflow Declarative
Pipelines, serverless).

## Resultados medidos (29/12/2026)

Carga das DFP de 2010 a 2026 (exercícios desde 2009) e do cadastro:

| Camada | Tabela | Linhas |
|---|---|---|
| bronze | `balanco` + `resultado` | 8.970.745 |
| prata | `demonstracoes` | 4.806.646 |
| prata | `contas_conflitantes` | 85 |
| prata | `companhias` | 2.540 (2.535 companhias, 5 com mudança registrada) |
| ouro | `fundamentos_anuais` | 7.076 |
| ouro | `indicadores_credito` | 6.685 exercícios de 701 empresas não financeiras |

- **Tempo:** 76 s de ingestão e 204 s de pipeline, em computação serverless.
- **Custo de referência:** cerca de R$ 5 por duas execuções completas com um ano de dados,
  somadas aos testes de conferência (medido no Azure Cost Management).
- **Conferência com a fonte:** calculada à parte, direto dos CSVs. A camada bronze tem as
  linhas de cada arquivo (e uma cópia a mais dos arquivos de 2024 que a CVM republicou), e a
  camada prata tem exatamente uma linha por chave distinta.
- **Repetição:** rodar o job de novo, sem arquivos novos, manteve todas as contagens.
- **Limite conhecido:** 85 contas de 11 companhias têm mais de um valor na entrega vigente da
  CVM, sem indicação de qual vale. Ficam listadas em `silver.contas_conflitantes`, e a camada
  ouro marca os 3 exercícios em que uma conta-chave foi afetada.

## Decisões de projeto

| Problema | Decisão |
|---|---|
| A CVM republica o zip do ano corrente toda semana | Cada CSV só é gravado na landing se o SHA-256 mudou (manifesto). Rodar duas vezes não gera arquivos novos para o Auto Loader. |
| Companhias reapresentam balanços e entregam novas versões | A camada prata usa AUTO CDC com chave conta + período e sequência `(dt_refer, versao, snapshot)`. O valor que fica é sempre o da entrega mais recente, inclusive o `PENÚLTIMO` reapresentado no ano seguinte. |
| Escala em milhares ou unidades | Convertido para reais na camada prata (`valor_brl`, `decimal(38,2)`). |
| Bancos e seguradoras usam outro plano de contas | A camada ouro identifica o modelo pela descrição das contas 2.01, 2.01.04 e 3.05 e calcula indicadores só para empresas não financeiras. |
| O cadastro traz nome, telefone e e-mail de responsáveis | Essas colunas ficam só na camada bronze (acesso restrito) e não passam para a camada prata. |
| O cadastro repete o CNPJ de companhias com mais de um mercado ou registro | Fica uma linha por CNPJ, com prioridade para o registro ativo, e os mercados são reunidos. O histórico vem do AUTO CDC a partir de snapshot. |
| Algumas companhias não fecham o ano em dezembro | O resultado anual é reconhecido pela duração do período (350 a 380 dias), não pela data de início. |
| A CVM às vezes publica a mesma conta com valores diferentes na mesma entrega | O pipeline não escolhe em silêncio: a camada prata lista menor, maior e valor adotado, e a camada ouro traz `contas_em_conflito` por exercício, com uma expectativa que conta os casos. |
| Reapresentações trazem o balanço de abertura (1º de janeiro) | Não conta como exercício na camada ouro. O crescimento só compara exercícios com um ano de distância. |
| Mudança de layout pela CVM | A camada bronze lê com schema explícito e confere o cabeçalho (`enforceSchema=false`): o pipeline falha em vez de gravar colunas trocadas. |

## Competências do DP-750 cobertas

| Tema | Onde |
|---|---|
| Unity Catalog: catálogo, schemas, volume, permissões | [`resources/catalog.yml`](resources/catalog.yml), permissões da camada ouro no alvo `prod` de [`databricks.yml`](databricks.yml) |
| Ingestão incremental com Auto Loader | [`src/pipeline/bronze.py`](src/pipeline/bronze.py) |
| Lakeflow Declarative Pipelines, expectativas de qualidade | [`src/pipeline/silver.py`](src/pipeline/silver.py), [`src/pipeline/gold.py`](src/pipeline/gold.py) |
| CDC e SCD tipo 1 e 2 (AUTO CDC) | [`src/pipeline/silver.py`](src/pipeline/silver.py) |
| Liquid clustering | `cluster_by` nas tabelas bronze, prata e ouro |
| Lakeflow Jobs: dependências, agenda, novas tentativas, serverless | [`resources/job.yml`](resources/job.yml) |
| Databricks Asset Bundles, alvos dev e prod, `run_as` | [`databricks.yml`](databricks.yml) |
| CI/CD com GitHub Actions | [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |

## Estrutura

```
databricks.yml            bundle: variáveis, alvos dev/prod, artefato wheel
resources/                catálogo (schemas, volume), pipeline e job
src/cvm_lakehouse/        pacote Python (vira wheel)
  sources.py              URLs e nomes de arquivo da CVM
  manifest.py             controle de hashes da landing
  ingest.py               download → landing (entry point "ingest")
  schemas.py              layouts dos CSVs
  accounts.py             contas usadas na camada ouro
  transforms.py           transformações PySpark testáveis
src/pipeline/             bronze.py · silver.py · gold.py
tests/                    pytest (os testes Spark rodam no CI, com Java)
docs/setup-azure.md       preparação do Azure e do workspace
```

## Como rodar

Pré-requisitos e preparação do Azure: [docs/setup-azure.md](docs/setup-azure.md).

```bash
pip install -r requirements-dev.txt
pytest                                   # testes locais
databricks bundle validate               # confere o bundle
databricks bundle deploy                 # implanta no alvo dev
databricks bundle run cvm_lakehouse_job  # ingestão + pipeline
```

Para testar só a ingestão, sem Databricks:

```bash
python -c "import sys; sys.path.insert(0, 'src'); from cvm_lakehouse import ingest; ingest.run(['--landing', './data/landing', '--anos-dfp', '2024'])"
```

## Dados

- Fonte: [Portal de Dados Abertos da CVM](https://dados.cvm.gov.br/), conjuntos
  `cia_aberta-doc-dfp`, `cia_aberta-doc-itr` e `cia_aberta-cad`.
- Período padrão: arquivos DFP de 2010 até o ano corrente (exercícios desde 2009, pelo
  `PENÚLTIMO` do arquivo de 2010) e ITR desde 2024. Ajustável pelas variáveis
  `anos_dfp` e `anos_itr` do bundle.
- Demonstrações ingeridas: BPA, BPP, DRE e DFC (método indireto), consolidadas e
  individuais, além do índice de entregas.

## Próximas etapas

- [x] Testes Spark no CI
- [x] Primeira execução no Azure, com um ano de dados
- [x] Carga desde 2010, conferida com a fonte
- [x] Marcar as contas com valores conflitantes na fonte
- [ ] Carga do ITR
- [ ] Deploy em `prod` por service principal, acionado por tag
- [ ] Máscara de coluna e filtro de linha na camada bronze do cadastro
- [ ] Monitoramento da camada ouro (Lakehouse Monitoring) e alertas do job
- [ ] Atributos da camada ouro alimentando o modelo de risco, com experimentos no MLflow
