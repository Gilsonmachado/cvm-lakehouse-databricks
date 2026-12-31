# Lakehouse CVM no Azure Databricks

Pipeline de dados de ponta a ponta sobre os **dados abertos de companhias abertas da CVM**
(DFP anual, ITR trimestral e cadastro), em arquitetura medalhão no Azure Databricks,
com tudo definido como código e testado por CI.

> **Status:** em produção no Azure Databricks (serverless), com as DFP desde 2010 e os ITR
> desde 2024. O job roda como service principal, e a camada ouro alimenta o modelo de risco.
> A agenda semanal está pausada para não gerar custo.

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
    B --> G3[gold.painel_risco]
    G3 --> M[modelo de risco]
```

Um **job** (Lakeflow Jobs) tem agenda para toda segunda-feira: a tarefa `ingerir_cvm` baixa os zips,
`criar_mascara` mantém a função que protege os dados pessoais e, se as duas terminam bem,
`atualizar_medalhao` atualiza o pipeline (Lakeflow Declarative
Pipelines, serverless).

## Resultados medidos (29/12/2026)

Ambiente de desenvolvimento. Carga das DFP de 2010 a 2026 (exercícios desde 2009), dos ITR de 2024 a 2026 e do cadastro:

| Camada | Tabela | DFP | ITR |
|---|---|---|---|
| bronze | `balanco` + `resultado` | 8.970.745 | 5.817.304 |
| prata | `demonstracoes` | 4.806.646 | 3.912.633 |
| prata | `contas_conflitantes` | 85 | 84 |

| Camada | Tabela | Linhas |
|---|---|---|
| prata | `companhias` | 2.540 (2.535 companhias, 5 com mudança registrada) |
| ouro | `fundamentos_anuais` | 7.076 |
| ouro | `indicadores_credito` | 6.685 exercícios de 701 empresas não financeiras |
| ouro | `painel_risco` | 7.066 (inclui bancos e seguradoras) |

- **Tempo (ingestão + pipeline, serverless):** 76 s + 204 s na carga das DFP; 50 s + 153 s
  na dos ITR.
- **Produção:** carga completa em 83 s + 203 s. As três tabelas da camada ouro são idênticas
  às de desenvolvimento, linha a linha.
- **Custo (Azure Cost Management):** R$ 24,51 no dia das cargas completas, somando três
  cargas (DFP e ITR em desenvolvimento, tudo em produção), correções e conferências.
- **Conferência com a fonte:** calculada à parte, direto dos CSVs. A camada bronze tem as
  linhas de cada arquivo (e uma cópia a mais dos arquivos de 2024 que a CVM republicou), e a
  camada prata tem exatamente uma linha por chave distinta.
- **Repetição:** rodar o job de novo, sem arquivos novos, manteve todas as contagens.
- **Limite conhecido:** 169 contas (85 na DFP, de 11 companhias, e 84 no ITR, de 3) têm mais de um
  valor na entrega vigente da CVM, sem indicação de qual vale. Ficam listadas em `silver.contas_conflitantes`, e a camada
  ouro marca os 3 exercícios em que uma conta-chave foi afetada.

## Efeito no modelo de risco

O modelo foi ajustado de novo com os dados de `gold.painel_risco`, com o mesmo corte temporal
(treino até 2017, teste de 2018 a 2024). AUC de teste com IC 95%:

| Estágio | Entrada | Cox | Persistência (linha de base) |
|---|---|---|---|
| Stage 2 | painel antigo | 0,934 [0,913 – 0,953] | 0,902 [0,855 – 0,943] |
| Stage 2 | `painel_risco` | 0,925 [0,897 – 0,948] | 0,910 [0,866 – 0,945] |
| Stage 3 | painel antigo | 0,972 [0,956 – 0,987] | 0,929 [0,908 – 0,950] |
| Stage 3 | `painel_risco` | 0,971 [0,952 – 0,984] | 0,932 [0,908 – 0,953] |

- **O pipeline revelou defeitos no painel antigo.** O lucro vinha da DRA, cuja linha 4.01 está
  zerada em muitas entregas: 407 exercícios com lucro zero, contra 107 na DRE. Faltava também
  o patrimônio líquido de 121 exercícios. O repositório do modelo foi corrigido.
- **O ganho sobre a linha de base se sustenta só no Stage 3.** A diferença de AUC, pareada e
  reamostrando empresas, é de +0,039 [+0,017; +0,060] no Stage 3 e de +0,015 [−0,025; +0,063]
  no Stage 2.
- **Leitura direta e exercícios novos.** O repositório do modelo lê `gold.painel_risco` com
  Databricks Connect. Nos exercícios de 2025 em diante, que o modelo nunca viu, o AUC foi de
  0,978 no Stage 3 (linha de base 0,943) e de 0,894 no Stage 2 (0,935), com só 6 eventos em
  cada um: diferenças não significativas.
- **Valor da época ou reapresentado?** O painel usa o valor publicado na época, para não levar
  informação futura ao treino. Com os valores reapresentados, o AUC do Cox seria 0,923 e
  0,967: neste caso, a diferença é pequena.

## Decisões de projeto

| Problema | Decisão |
|---|---|
| A CVM republica o zip do ano corrente toda semana | Cada CSV só é gravado na landing se o SHA-256 mudou (manifesto). Rodar duas vezes não gera arquivos novos para o Auto Loader. |
| Companhias reapresentam balanços e entregam novas versões | A camada prata usa AUTO CDC com chave conta + período e sequência `(dt_refer, versao, snapshot)`. O valor que fica é sempre o da entrega mais recente, inclusive o `PENÚLTIMO` reapresentado no ano seguinte. |
| O modelo de risco precisa do que se sabia na data da previsão | `gold.painel_risco` parte da camada bronze e prefere a entrega do próprio exercício; a reapresentação só entra quando ela não existe. Valor que a entrega contradiz é descartado. |
| Escala em milhares ou unidades | Convertido para reais na camada prata (`valor_brl`, `decimal(38,2)`). |
| Bancos e seguradoras usam outro plano de contas | A camada ouro identifica o modelo pela descrição das contas 2.01, 2.01.04 e 3.05 e calcula indicadores só para empresas não financeiras. |
| O cadastro traz nome, telefone e e-mail de responsáveis | As 19 colunas pessoais ficam só na camada bronze, com máscara de coluna do Unity Catalog: quem não é do grupo autorizado vê `***`. Elas não passam para a camada prata. |
| O cadastro repete o CNPJ de companhias com mais de um mercado ou registro | Fica uma linha por CNPJ, com prioridade para o registro ativo, e os mercados são reunidos. O histórico vem do AUTO CDC a partir de snapshot. |
| Algumas companhias não fecham o ano em dezembro | O resultado anual é reconhecido pela duração do período (350 a 380 dias), não pela data de início. |
| A CVM às vezes publica a mesma conta com valores diferentes na mesma entrega | O pipeline não escolhe em silêncio: a camada prata lista menor, maior e valor adotado, e a camada ouro traz `contas_em_conflito` por exercício, com uma expectativa que conta os casos. |
| Reapresentações trazem o balanço de abertura (1º de janeiro) | Não conta como exercício na camada ouro. O crescimento só compara exercícios com um ano de distância. |
| Mudança de layout pela CVM | A camada bronze lê com schema explícito e confere o cabeçalho (`enforceSchema=false`): o pipeline falha em vez de gravar colunas trocadas. |

## Competências do DP-750 cobertas

| Tema | Onde |
|---|---|
| Unity Catalog: catálogo, schemas, volume, permissões | [`resources/catalog.yml`](resources/catalog.yml), permissões da camada ouro no alvo `prod` de [`databricks.yml`](databricks.yml) |
| Máscara de coluna para dados pessoais | [`src/cvm_lakehouse/governance.py`](src/cvm_lakehouse/governance.py), aplicada em [`src/pipeline/bronze.py`](src/pipeline/bronze.py) |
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
  governance.py           máscara dos dados pessoais (entry point "governanca")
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
- [x] Carga do ITR, conferida com a fonte
- [x] Camada ouro alimentando o modelo de risco
- [x] Produção rodando como service principal
- [ ] Deploy em `prod` pelo CI, acionado por tag
- [x] Máscara de coluna nos dados pessoais do cadastro
- [ ] Monitoramento da camada ouro (Lakehouse Monitoring) e alertas do job
- [ ] Registrar os experimentos do modelo no MLflow
