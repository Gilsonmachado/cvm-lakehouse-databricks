# Preparação do Azure e do workspace

Passos feitos uma vez, antes do primeiro `databricks bundle deploy`.

## 1. Custo sob controle

1. Crie um grupo de recursos só para o projeto (ex.: `rg-cvm-lakehouse`).
2. Em **Cost Management → Budgets**, crie um orçamento mensal para esse grupo com alertas
   em 50%, 80% e 100%.
3. Use computação serverless (pipeline e job já estão configurados assim): não há cluster
   ligado esperando trabalho.

## 2. Workspace Azure Databricks

1. Crie um workspace **Premium** no grupo de recursos. Workspaces novos já vêm com o
   Unity Catalog habilitado.
2. Confirme em **Catalog** que o workspace está ligado a um metastore.

## 3. Catálogos

Num editor SQL do workspace, com permissão de criar catálogos:

```sql
CREATE CATALOG IF NOT EXISTS cvm_dev;
CREATE CATALOG IF NOT EXISTS cvm_prod;
```

Em workspaces com armazenamento padrão (Default Storage), crie por SQL ou pela interface:
a API `databricks catalogs create` recusa a criação sem um local de armazenamento.

Se o metastore não tiver armazenamento gerenciado padrão, inclua
`MANAGED LOCATION 'abfss://<container>@<conta>.dfs.core.windows.net/<pasta>'`, usando uma
external location já configurada com um Access Connector.

Schemas, volume, pipeline e job são criados pelo bundle; não crie à mão.

## 4. CLI e primeiro deploy (alvo dev)

```bash
databricks auth login --host https://<seu-workspace>.azuredatabricks.net
databricks bundle validate
databricks bundle deploy
databricks bundle run cvm_lakehouse_job
```

No alvo `dev` os nomes ganham o prefixo do seu usuário e o agendamento fica pausado.

## 5. CI/CD (GitHub Actions)

1. Crie um **service principal** no workspace, com um segredo OAuth.
2. Dê a ele `USE CATALOG` e `CREATE SCHEMA` nos catálogos.
3. No GitHub, em **Settings → Secrets and variables → Actions**:
   - secrets `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`;
   - variável `DATABRICKS_ENABLED` = `true`.

Com isso, todo push na `main` valida e implanta o alvo `dev`.

## 6. Produção

O alvo `prod` roda como o service principal (`run_as`) e dá leitura da camada ouro ao grupo
`analistas_cvm`. Crie o grupo e informe o Application ID:

```bash
databricks bundle deploy -t prod --var="service_principal_prod=<application-id>"
```
