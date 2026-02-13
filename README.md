# Plataforma de Dados — ELT Corporativo

**Kiosk Brands**

---

## Visão Executiva

Este projeto implementa a nova **Plataforma de Dados da Kiosk Brands**, construída para substituir gradualmente o pipeline legado e estabelecer uma base única, confiável e auditável para análise de dados e tomada de decisão.

A solução foi projetada para garantir:

* Confiabilidade dos dados
* Rastreabilidade completa das cargas
* Governança e padronização
* Escalabilidade para múltiplas marcas
* Base estável para BI e analytics

A plataforma consolida dados operacionais provenientes do sistema Saurus e outros sistemas legados em um **Data Warehouse corporativo em PostgreSQL**, organizado em camadas de processamento.

---

## Objetivo Estratégico

A plataforma possui três objetivos principais:

### 1. Substituição segura do pipeline legado

Garantir continuidade operacional enquanto o novo Data Warehouse é validado e adotado como fonte oficial de dados.

### 2. Fonte única de verdade (Single Source of Truth)

Centralizar regras de negócio e transformações de dados em uma camada confiável e versionada.

### 3. Base analítica para BI e operação

Disponibilizar dados consistentes e padronizados para dashboards, análises e acompanhamento operacional.

---

## Arquitetura da Plataforma

A arquitetura segue o padrão moderno de engenharia de dados em camadas:

```
Sistemas Operacionais (Saurus / Legado)
                ↓
            Bronze
                ↓
            Silver
                ↓
             Gold
                ↓
               BI
```

---

## Camadas de Dados

### Bronze — Ingestão

Camada responsável pela ingestão direta das fontes operacionais.

Características:

* dados mantidos próximos ao formato original
* histórico preservado
* rastreabilidade por carga
* suporte a reprocessamento

Função principal: garantir integridade da extração.

---

### Silver — Dados Conformados

Camada responsável pela padronização e aplicação de regras de negócio.

Inclui:

* normalização de dados
* deduplicação
* tratamento de status
* resolução de identificadores canônicos
* controle incremental de cargas

A Silver representa a **fonte confiável operacional do Data Warehouse**.

---

### Gold — Camada Analítica

Camada voltada ao consumo por BI e análises.

Características:

* modelos analíticos estáveis
* métricas padronizadas
* estrutura otimizada para consultas
* abstração das regras técnicas

A Gold é a **fonte oficial para dashboards e relatórios corporativos**.

---

## Orquestração e Automação

O pipeline de dados é totalmente automatizado por meio de orquestração de workflows, garantindo:

* execução controlada das cargas
* dependências entre etapas
* repetibilidade
* histórico de execuções
* redução de processos manuais

Cada marca da empresa possui pipelines independentes, permitindo escalabilidade e isolamento de processos.

---

## Controle e Auditoria de Dados

A plataforma inclui uma camada de controle dedicada, responsável por:

* registro de execuções do pipeline
* controle incremental por watermark
* rastreabilidade das cargas
* base para reconciliação com o legado

Esse controle permite identificar com precisão:

* quando dados foram carregados
* qual origem foi utilizada
* quais registros foram alterados

---

## Estratégia de Migração do Legado (Cutover)

A substituição do pipeline legado segue uma estratégia de migração segura baseada em:

1. Execução paralela entre legado e DW
2. Reconciliação automática de métricas
3. Validação de consistência de dados
4. Migração gradual do BI
5. Desativação controlada do legado

Essa abordagem reduz riscos operacionais e garante continuidade do negócio.




---
## Segurança

Boas práticas adotadas:

separação por schemas (bronze, silver, gold, control)

princípio do menor privilégio

controle de execuções

versionamento do pipeline

Credenciais devem ser gerenciadas via:

variáveis de ambiente

Airflow Connections

## Como rodar o projeto

Subir ambiente local

**C:\Users\Denílson Correia\Documents\astro_kiosk>astro dev start**

# astro dev start  <----

Executar DAG

Via interface do Airflow:

http://localhost:8080

Rodar DBT

Dentro do container ou pasta dbt:

dbt run
dbt test


---
## Governança de Dados

A plataforma foi projetada com foco em governança:

* separação por camadas de dados
* versionamento das transformações
* testes de qualidade automatizados
* padronização de regras de negócio
* rastreabilidade de alterações
* controle de acessos por camada

---

## Benefícios para a Empresa

A implantação da nova plataforma traz ganhos diretos:

* Redução de dependência do pipeline legado
* Maior confiabilidade dos dados corporativos
* Base analítica consistente para BI
* Automação de processos de dados
* Rastreabilidade completa das cargas
* Escalabilidade para novas marcas e fontes
* Centralização das regras de negócio

---

## Estado Atual do Projeto

O projeto encontra-se em fase de migração do legado para o Data Warehouse corporativo.

Já implementado:

* Arquitetura Bronze / Silver / Gold
* Pipeline automatizado
* Controle incremental
* Camada de auditoria
* Modelagem analítica inicial

Em evolução:

* Reconciliação automatizada com legado
* Consolidação da camada Gold
* Observabilidade do pipeline
* Cutover do BI

---
