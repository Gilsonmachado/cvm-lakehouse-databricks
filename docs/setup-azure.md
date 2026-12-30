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

O alvo `prod` usa o catálogo `cvm_prod` e roda como um service principal (`run_as`), sem
depender do usuário de quem implanta.

1. Crie o service principal. Para o `run_as` ele não precisa de segredo:

   ```bash
   databricks service-principals create --display-name sp-cvm-lakehouse-prod --active
   ```

   Ative também **Workspace access** nas configurações dele (Settings → Identity and access →
   Service principals → Configurations). Sem isso, o job falha antes de começar.

2. Dê a ele acesso ao catálogo:

   ```sql
   GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW,
         READ VOLUME, WRITE VOLUME ON CATALOG cvm_prod TO `<application-id>`;
   ```

   Depois do primeiro deploy, que cria os schemas, permita também a função de máscara:

   ```sql
   GRANT CREATE FUNCTION ON SCHEMA cvm_prod.bronze TO `<application-id>`;
   ```

3. Dê a quem implanta o papel **Service Principal User** nesse service principal
   (Settings → Identity and access → Service principals → Permissions). Ser o criador não
   basta: sem o papel, o deploy falha com `PERMISSION_DENIED`. A permissão pode levar alguns
   segundos para valer.
4. Implante, informando quem lê a camada ouro:

   ```bash
   databricks bundle deploy -t prod \
     --var="service_principal_prod=<application-id>" \
     --var="grupo_analistas=<grupo da conta ou usuário>"
   databricks bundle run cvm_lakehouse_job -t prod \
     --var="service_principal_prod=<application-id>"
   ```

A agenda semanal nasce pausada, para não gerar custo recorrente. Para ligá-la, inclua
`--var="agenda_prod=UNPAUSED"` no deploy.

A pasta `/Workspace/Shared` pode ser alterada por qualquer usuário do workspace. Com mais de
uma pessoa, mude o `root_path` do alvo `prod` para uma pasta restrita.

## 7. Dados pessoais

As colunas de contato e de responsáveis do cadastro aparecem como `***`. Para liberar os
valores reais a alguém, crie na **conta** (não só no workspace) o grupo `cvm_dados_pessoais`
e inclua a pessoa. Outro nome de grupo pode ser informado em `grupo_dados_pessoais`. Enquanto
o grupo não existir, ninguém vê os valores.

A máscara vale para a tabela. O CSV original continua no volume da landing, então não conceda
`READ VOLUME` a quem não pode ver esses dados.
