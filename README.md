# Pesquisador Data Engineer

Este é um projeto de engenharia de dados que coleta, processa e disponibiliza dados sobre acesso à banda larga no Brasil.

## Como Rodar o Projeto

Para rodar o projeto, você precisa ter o Docker e o Docker Compose instalados.

1.  **Clone o repositório:**
    ```bash
    git clone <git@github.com:VINIA6/PESQUISADOR-DATA-ENGINEER.git>
    cd PESQUISADOR-DATA-ENGINEER
    ```

2.  **Suba os containers:**
    ```bash
    docker-compose up -d
    ```

3. **Importe os arquivos .json no n8n:**
    ```bash
    (ETL) Ingestão e Processamento - Anatel Banda Larga.json
    Agent SQL.json
    ```
### Links de Acesso

-   **Jupyter Notebook (Spark):** [http://localhost:8888](http://localhost:8888)
-   **Spark UI:** [http://localhost:4040](http://localhost:4040)
-   **API:** [http://localhost:5001](http://localhost:5001)
-   **n8n:** [http://localhost:5678](http://localhost:5678)
-   **PostgreSQL:** A base de dados está disponível na porta `5433`.

### ETL (Extração, Transformação e Carga)

O processo de ETL é o coração do projeto e é orquestrado pelo n8n, que executa uma sequência de scripts Python para baixar, processar e analisar os dados.

#### 1. Orquestração com n8n

-   **Workflow**: `(ETL) Ingestão e Processamento - Anatel Banda Larga.json`
-   **Decisão**: Utilizar o n8n como orquestrador permite a criação de um fluxo de trabalho visual e de fácil manutenção. Ele é responsável por disparar os scripts na ordem correta, gerenciar dependências e facilitar o agendamento e o monitoramento de execuções.

#### 2. Ingestão de Dados (`src/download.py`)

-   **Responsabilidade**: Este script é responsável por baixar os dados de acesso à banda larga fixa diretamente do site da Anatel.
-   **Tomada de Decisão**:
    -   **Download Incremental com ETag**: Para otimizar o processo e evitar downloads desnecessários, o script utiliza o cabeçalho `ETag` do HTTP. Ele armazena o `ETag` da última versão baixada em uma tabela de metadados no PostgreSQL. Antes de um novo download, ele verifica se o `ETag` no servidor mudou. Os dados só são baixados se houver uma nova versão, economizando tempo e banda.
    -   **Gerenciamento de Metadados**: A criação da tabela `pipeline_metadata` para armazenar o `ETag` torna o processo de ingestão idempotente e resiliente.

#### 3. Processamento e Transformação (`src/process.py`)

-   **Responsabilidade**: Script principal do ETL, que utiliza PySpark para processar grandes volumes de dados de forma distribuída.
-   **Tomada de Decisão**:
    -   **Uso de PySpark**: A escolha do Spark foi motivada pela necessidade de processar um volume de dados que pode crescer consideravelmente, garantindo escalabilidade e performance.
    -   **Arquitetura Medallion (Bronze, Silver, Gold)**:
        -   **Staging (Bronze)**: Os dados brutos são carregados em tabelas de `staging` (`staging_acessos_raw`, `staging_colunas_raw`). A decisão de usar o modo `overwrite` nesta etapa garante que a cada execução, a área de staging reflita exatamente a fonte de dados, facilitando a depuração e o reprocessamento.
        -   **Transformação (Silver)**: Os dados passam por um processo de limpeza, tipagem, e normalização. A transformação mais crítica aqui é o **unpivot** dos arquivos que possuem anos como colunas, convertendo-os de um formato largo (wide) para um formato longo (long), que é muito mais adequado para análises.
        -   **Consolidação (Gold)**: Os dados transformados e harmonizados são unificados em uma tabela final, `acessos_banda_larga_consolidado`.
    -   **Carga Incremental na Tabela Gold**: Para a tabela final (gold), a estratégia adotada é de carga incremental. O script verifica a data mais recente (`data_referencia`) presente na tabela e insere apenas os registros novos. Isso otimiza drasticamente o tempo de carregamento e o uso de recursos.
    -   **Geração de Chave Única (ID)**: Uma chave primária (`id`) é gerada usando um hash `SHA2` de colunas que identificam unicamente um registro. Isso garante a integridade dos dados e evita duplicatas na camada final.

#### 4. Geração de Análises (`src/analyze.py`)

-   **Responsabilidade**: Após o processamento principal, este script gera tabelas agregadas (data marts) para análises específicas que alimentarão a API.
-   **Tomada de Decisão**:
    -   **Criação de Data Marts**: Em vez de fazer agregações complexas em tempo real na API, este script pré-calcula as visões analíticas mais importantes (ex: acessos por região, evolução por tecnologia). Isso resulta em uma performance muito superior para as consultas da API, já que ela apenas lê dados de tabelas menores e já processadas.
    -   **Tabelas Geradas**:
        -   `analise_acessos_por_regiao_ultimo_ano`
        -   `analise_acessos_por_uf_ultimo_ano`
        -   `analise_evolucao_tecnologia_3_anos`

### API

A API foi desenvolvida em Flask e segue uma arquitetura em camadas para garantir a separação de responsabilidades, manutenibilidade e testabilidade.

-   **`routes.py`**: Ponto de entrada da API. Define os endpoints (URLs), os métodos HTTP aceitos (GET, POST, etc.) e os associa aos seus respectivos `controllers`.
-   **`controllers`**: Camada responsável por receber as requisições HTTP, validar os parâmetros de entrada e orquestrar a execução da lógica de negócio. Eles invocam os `use_cases` apropriados e formatam a resposta (JSON) a ser enviada ao cliente.
-   **`use_cases`**: Contém a lógica de negócio principal da aplicação. Cada caso de uso encapsula uma funcionalidade específica (ex: "buscar análise de acessos por UF"). Eles são responsáveis por interagir com os `repositories` para buscar ou persistir dados.
-   **`repositories`**: Camada de abstração de acesso a dados. É a única camada que "sabe" como se comunicar com o banco de dados. Ela executa as consultas SQL para ler os dados das tabelas (principalmente das tabelas de análise pré-calculadas).
-   **`factories`**: Utiliza o padrão de projeto Factory para criar as instâncias das classes de `controllers`, `use_cases` e `repositories`, gerenciando as injeções de dependência de forma limpa.
-   **Autenticação**: A API é protegida por um sistema de autenticação baseado em JWT (JSON Web Tokens). O endpoint `/login` permite que um usuário obtenha um token de acesso, que deve ser enviado no cabeçalho `Authorization` de todas as outras requisições.

### Agent SQL com n8n

-   **Workflow**: `Agent SQL.json`
-   **Decisão**: Para permitir consultas mais flexíveis e não previstas na API, foi criado um "Agente SQL" utilizando as ferramentas de IA do n8n.
-   **Funcionamento**:
    1.  O workflow recebe uma pergunta em linguagem natural (ex: "Qual o total de acessos de fibra ótica no Ceará em 2023?").
    2.  Um modelo de linguagem (LLM) configurado no n8n interpreta a pergunta.
    3.  O LLM tem acesso ao schema (estrutura) do banco de dados e consegue traduzir a pergunta do usuário em uma consulta SQL válida.
    4.  A consulta SQL é executada diretamente no banco de dados PostgreSQL.
    5.  O resultado é retornado para o usuário.
-   **Vantagem**: Essa abordagem oferece uma interface de consulta extremamente poderosa e intuitiva, permitindo que usuários de negócio explorem os dados sem precisar conhecer SQL.

## Melhorias e Otimizações Futuras

Apesar de funcional e robusto, o pipeline de ETL pode ser aprimorado com as seguintes implementações:

1.  **Execução Condicional no n8n**:
    -   **Problema**: Atualmente, os scripts de processamento (`process.py`) e análise (`analyze.py`) rodam a cada execução do workflow, mesmo que nenhum dado novo tenha sido baixado.
    -   **Solução**: O script `download.py` já foi programado para retornar um JSON `{"novos_dados": true/false}`. Poderíamos usar um nó "IF" no n8n para ler essa saída. Os passos de processamento e análise só seriam executados se `novos_dados` for `true`, economizando um tempo de processamento Spark considerável quando não há atualizações.

2.  **Tratamento de Erros e Retentativas (Retries)**:
    -   **Problema**: Se um dos scripts falhar (por exemplo, por uma instabilidade momentânea na rede ao conectar com o banco), o workflow inteiro para e requer intervenção manual.
    -   **Solução**: Implementar uma lógica de retentativas (retries) no n8n para os nós que executam os scripts. Poderíamos configurar para que ele tente executar o script novamente 2 ou 3 vezes com um pequeno intervalo antes de falhar de vez.

3.  **Notificações Automáticas**:
    -   **Problema**: A equipe não é notificada automaticamente sobre o status do pipeline. É preciso verificar manualmente os logs do n8n para saber se tudo correu bem.
    -   **Solução**: Configurar nós de notificação no final do workflow. Utilizando os nós de E-mail, Slack ou Microsoft Teams do n8n, poderíamos enviar uma mensagem de "Sucesso" ao final de uma execução bem-sucedida ou, mais importante, uma mensagem de "Falha" detalhando o erro caso algo dê errado.

4.  **Paralelização das Análises**:
    -   **Problema**: No script `analyze.py`, as análises (por Região/UF e por evolução de tecnologia) rodam em sequência.
    -   **Solução**: Como as análises são independentes entre si, poderíamos refatorar o script `analyze.py` para aceitar um argumento que especifique qual análise rodar. No n8n, após o `process.py` terminar, poderíamos disparar dois nós em paralelo, cada um chamando `analyze.py` com um argumento diferente. Isso reduziria o tempo total da etapa de análise.

5.  **Testes de Qualidade de Dados (Data Quality Checks)**:
    -   **Problema**: O pipeline assume que os dados da fonte estão corretos. Uma mudança no schema ou dados corrompidos na origem poderiam poluir a tabela final sem que ninguém perceba.
    -   **Solução**: Criar um novo script Python (`data_quality.py`, por exemplo) a ser executado após o `process.py`. Este script poderia rodar uma série de testes (ex: verificar se colunas chave contêm nulos, se o número de acessos é sempre positivo, etc.). Se um teste falhar, o n8n poderia interromper o fluxo e enviar uma notificação de erro, prevenindo que dados de má qualidade cheguem à camada final.

6.  **Aprimoramento do Agent SQL**:
    -   **Problema**: O agente atual, embora funcional, pode ter dificuldades com perguntas muito complexas ou ambíguas e depende de um prompt com o schema do banco de dados fixo.
    -   **Solução (Engenharia de Prompt e Novos Fluxos)**:
        -   **Aprendizado com Poucos Exemplos (Few-Shot Learning)**: Aprimorar o prompt principal do LLM que gera o SQL. Em vez de apenas descrever as tabelas, podemos incluir 2 ou 3 exemplos de perguntas e a consulta SQL correta correspondente. Isso serve como um "guia prático" para o modelo e melhora drasticamente a precisão na geração de queries complexas.
        -   **Fluxo de Desambiguação**: Para perguntas vagas como "como estão os acessos?", o fluxo atual pode falhar. Poderíamos criar um passo intermediário: um primeiro LLM avalia a pergunta do usuário. Se for ambígua, em vez de gerar SQL, ele gera uma pergunta de esclarecimento ("Você quer ver os acessos por UF, por tecnologia ou a evolução anual?"). O workflow retornaria essa pergunta ao usuário, tornando o agente mais interativo e conversacional.
        -   **Cache de Consultas**: Implementar um sistema de cache (usando a tabela de metadados do Postgres ou Redis). Antes de acionar o LLM, o n8n verificaria se a mesma pergunta já foi feita recentemente. Se sim, ele retornaria o resultado salvo, economizando custos de API com o LLM e entregando a resposta muito mais rápido.
        -   **Loop de Auto-Correção e Validação**: Adicionar um passo de validação após a geração do SQL. O n8n tentaria executar a query com `LIMIT 1` dentro de uma transação que é imediatamente desfeita (ROLLBACK). Se a query falhar, o erro retornado pelo banco de dados seria enviado de volta ao LLM com a instrução: "Sua query falhou com o erro X. Por favor, corrija-a.". Isso cria um agente que aprende com os próprios erros.
