# Payment Consumer

Worker assíncrono que consome solicitações de pagamento do RabbitMQ, solicita o processamento a um serviço de pagamentos e comunica o resultado ao serviço de checkout. O projeto implementa o consumidor e os clientes HTTP; os serviços externos e a publicação inicial das mensagens pertencem a outros componentes.

## Índice

- [Apresentação](#apresentação)
- [Tecnologias](#tecnologias-utilizadas)
- [Arquitetura](#arquitetura-do-sistema)
- [Estrutura](#estrutura-de-diretórios)
- [Fluxo](#fluxo-de-funcionamento)
- [Diagramas técnicos](#diagramas-técnicos)
- [Instalação e configuração](#instalação-e-configuração)
- [Variáveis de ambiente](#variáveis-de-ambiente)
- [Endpoints e integrações](#endpoints-e-integrações)
- [Testes](#testes)
- [Segurança e confiabilidade](#segurança-e-confiabilidade)
- [Decisões arquiteturais](#decisões-arquiteturais)
- [Melhorias futuras](#melhorias-futuras)
- [Licença e informações adicionais](#licença-e-informações-adicionais)

## Apresentação

O **Payment Consumer** automatiza a etapa de processamento de pagamentos iniciada por mensagens de checkout. Seu objetivo é receber uma solicitação durável pela fila `payment.request`, validar os dados, chamar o serviço de pagamento e, em caso de sucesso, notificar o serviço de checkout com o identificador da transação.

### Funcionalidades implementadas

- Consumo assíncrono de mensagens RabbitMQ com `aio-pika`.
- Validação estrutural da mensagem por modelos Pydantic.
- Chamada HTTP ao serviço de pagamento e callback HTTP para checkout.
- Retentativas locais para falhas de rede ou erros HTTP 5xx no serviço de pagamento, com espera exponencial.
- Republicação de mensagens com contador `x-retry-count` e encaminhamento à fila de dead letter após o limite configurado.

O repositório não contém API HTTP de entrada, persistência própria ou publicação inicial das mensagens. Esses elementos não são atribuídos a este serviço nesta documentação.

## Tecnologias utilizadas

| Categoria | Tecnologia | Uso identificado |
|---|---|---|
| Linguagem | Python 3.13 ou superior | Implementação do worker |
| Mensageria | RabbitMQ, `aio-pika` | Consumo, confirmação e republicação de mensagens |
| HTTP | `httpx` | Chamadas assíncronas aos serviços de pagamento e checkout |
| Validação | Pydantic 2 | Modelos `PaymentRequest` e `PaymentMethod` |
| Configuração | `python-dotenv` | Carregamento do `.env` pelo `main.py` |
| Gerenciamento de dependências | `uv`, `uv.lock` | Dependências e sincronização do ambiente |
| Empacotamento | `uv_build` | Backend de build declarado no `pyproject.toml` |

Não foram identificados framework web, banco de dados, sistema de autenticação, ferramenta de testes ou infraestrutura de implantação configurada no repositório.

## Arquitetura do sistema

O sistema é um consumidor de mensagens com processamento assíncrono. `PaymentConsumer` declara e vincula as filas e exchanges, valida cada mensagem e coordena as chamadas. `PaymentClient` integra com o serviço de pagamento; `CheckoutClient` envia o resultado ao serviço de checkout. Os clientes e o broker são dependências externas.

```mermaid
flowchart LR
    Producer[Publicador externo] -->|mensagem de pagamento| Exchange[checkout.exchange]
    Exchange -->|payment.request| Queue[ Fila payment.request ]
    Queue --> Worker[PaymentConsumer]
    Worker --> Model[PaymentRequest / PaymentMethod]
    Worker -->|POST /payments/process| Payment[Serviço de pagamentos]
    Payment -->|transactionId| Worker
    Worker -->|POST /checkout/payment_processed| Checkout[Serviço de checkout]
    Queue -. mensagem rejeitada .-> DLExchange[checkout.exchange.dl]
    DLExchange --> DLQueue[Fila payment.request.dl]
```

O publicador externo e os serviços remotos aparecem como dependências do fluxo, não como módulos implementados neste repositório. A mensagem enviada à dead letter depende da configuração RabbitMQ declarada ao criar a fila.

## Estrutura de diretórios

```text
.
├── consumer/
│   ├── checkout_client.py       # Cliente HTTP do serviço de checkout
│   ├── model.py                 # Modelos Pydantic da solicitação
│   ├── payment_client.py        # Cliente HTTP do serviço de pagamento
│   └── payment_consumer.py      # Configuração RabbitMQ e processamento
├── src/
│   └── payment_consumer/
│       └── __init__.py          # Módulo de pacote atualmente com função placeholder
├── main.py                      # Carrega .env e inicia o consumidor
├── pyproject.toml               # Metadados, dependências e script declarado
├── uv.lock                      # Versões resolvidas das dependências
├── .python-version              # Versão local do Python: 3.13
└── .gitignore                   # Ignora ambiente virtual, .env e artefatos Python
```

Não há diretório de testes, migrações, infraestrutura como código ou configuração de container rastreados no repositório.

## Fluxo de funcionamento

1. `main.py` carrega variáveis do `.env` e executa `PaymentConsumer.start()`.
2. O consumidor conecta ao RabbitMQ e declara exchanges diretas duráveis, a fila principal e a fila de dead letter.
3. Para cada mensagem, lê `x-retry-count`, decodifica o JSON e valida os campos em `PaymentRequest`.
4. `PaymentClient` envia os dados a `/payments/process`. Erros de rede, timeout e status 5xx podem ser repetidos até três tentativas, com espera exponencial de 1 e 2 segundos entre tentativas. Status 4xx não são repetidos pelo cliente.
5. Se o pagamento falha, o consumidor republica a mensagem com o contador incrementado; ao atingir `MAX_RETRIES = 10`, rejeita sem requeue para acionar a configuração de dead letter.
6. Se o pagamento tem sucesso, confirma a mensagem original e chama `/checkout/payment_processed` com `checkout_id` e `payment_id`.

```mermaid
flowchart TD
    Start[Iniciar main.py] --> Connect[Conectar ao RabbitMQ]
    Connect --> Consume[Consumir payment.request]
    Consume --> Parse[Decodificar JSON e validar PaymentRequest]
    Parse --> Valid{Mensagem válida?}
    Valid -->|Não| Retry{retry_count >= 10?}
    Valid -->|Sim| Pay[PaymentClient chama serviço de pagamentos]
    Pay --> Paid{Pagamento processado?}
    Paid -->|Não| Retry
    Retry -->|Não| Republish[Republicar com x-retry-count + 1]
    Republish --> Consume
    Retry -->|Sim| Reject[Rejeitar sem requeue]
    Reject --> DLQ[Fila payment.request.dl]
    Paid -->|Sim| Ack[Confirmar mensagem original]
    Ack --> Notify[Notificar serviço de checkout]
    Notify --> Consume
```

O fluxo atual confirma a mensagem principal antes da chamada de callback do checkout. Portanto, uma falha nessa chamada é registrada como erro de checkout, mas não causa nova entrega da mensagem original.

## Diagramas técnicos

### Sequência entre componentes

```mermaid
sequenceDiagram
    participant MQ as RabbitMQ
    participant PC as PaymentConsumer
    participant Model as PaymentRequest
    participant Pay as Serviço de pagamentos
    participant Checkout as Serviço de checkout
    MQ->>PC: entrega mensagem
    PC->>PC: lê x-retry-count e decodifica JSON
    PC->>Model: valida campos
    PC->>Pay: POST /payments/process
    Pay-->>PC: transactionId ou erro HTTP
    alt Pagamento processado
        PC->>MQ: ack
        PC->>Checkout: POST /checkout/payment_processed
        Checkout-->>PC: resposta HTTP
    else Falha antes do sucesso
        PC->>MQ: republica com contador ou nack sem requeue
    end
```

### Modelo de dados da mensagem

```mermaid
classDiagram
    class PaymentRequest {
        +int checkout_id
        +float total_amount
        +str customer_email
        +PaymentMethod payment_method
    }
    class PaymentMethod {
        +str type
        +str card_number
        +str card_expiry
        +str card_cvv
    }
    PaymentRequest *-- PaymentMethod
```

Não há entidades de banco de dados nem estados persistidos identificados; por isso, ERD e diagrama de estados não representam a implementação presente. O repositório também não define manifesto de implantação. O diagrama de arquitetura acima mostra somente a topologia lógica comprovada pelo código.

## Instalação e configuração

### Pré-requisitos

- Python 3.13 ou superior.
- [`uv`](https://docs.astral.sh/uv/) instalado.
- Instância RabbitMQ acessível.
- URLs base dos serviços de pagamento e checkout.

### Preparar e iniciar

```bash
git clone <URL_DO_REPOSITORIO>
cd payment-consumer
uv sync
```

Crie um arquivo `.env` na raiz com as variáveis descritas abaixo. Os valores de URL dependem do ambiente. Depois, inicie o processo:

```bash
uv run python main.py
```

O processo permanece ativo aguardando mensagens. Não há configuração de serviços externos incluída no repositório; o RabbitMQ e os dois serviços HTTP devem ser iniciados e acessíveis separadamente.

> O `pyproject.toml` declara o comando `payment-consumer`, mas o módulo apontado (`payment_consumer:main`) contém atualmente apenas uma função placeholder. Use `uv run python main.py` para executar o consumidor implementado.

## Variáveis de ambiente

As três variáveis são lidas pelo consumidor e necessárias para estabelecer conexões. O código não valida a presença delas na inicialização; valores ausentes podem causar falha ao criar clientes ou conectar ao broker.

| Variável | Finalidade | Obrigatória | Exemplo não sensível |
|---|---|---:|---|
| `RABBITMQ_URL` | URL de conexão do RabbitMQ | Sim | `amqp://guest:guest@localhost/` |
| `PAYMENT_SERVICE_URL` | URL base do serviço de pagamentos | Sim | `http://localhost:8001` |
| `CHECKOUT_SERVICE_URL` | URL base do serviço de checkout | Sim | `http://localhost:8002` |

Exemplo de arquivo local (substitua conforme seu ambiente):

```dotenv
RABBITMQ_URL=amqp://guest:guest@localhost/
PAYMENT_SERVICE_URL=http://localhost:8001
CHECKOUT_SERVICE_URL=http://localhost:8002
```

O `.env` é ignorado pelo Git. Não inclua credenciais reais em commits, logs ou documentação.

## Endpoints e integrações

Este projeto não expõe endpoints HTTP. As rotas abaixo são chamadas de saída identificadas nos clientes; formatos de resposta além dos campos consumidos não são definidos pelo código deste repositório.

| Integração | Método e rota | Corpo enviado | Resposta usada pelo consumidor |
|---|---|---|---|
| Serviço de pagamentos | `POST /payments/process` | `amount`, `payment_method` (`type`, `card_number`, `card_expiry`, `card_cvv`) e `customer_email` | JSON com `transactionId`; o código converte para `transaction_id` |
| Serviço de checkout | `POST /checkout/payment_processed` | `checkout_id` (inteiro) e `payment_id` (string) | O status HTTP determina sucesso; o corpo não é interpretado |

Exemplo do formato lógico de entrada consumido da fila:

```json
{
  "checkout_id": 123,
  "total_amount": 49.9,
  "customer_email": "cliente@example.test",
  "payment_method": {
    "type": "card",
    "card_number": "0000000000000000",
    "card_expiry": "12/30",
    "card_cvv": "000"
  }
}
```

O exemplo usa dados fictícios apenas para ilustrar os campos do modelo. Nenhum mecanismo de autenticação para RabbitMQ ou serviços HTTP é implementado no código do consumidor; eventual autenticação em rede precisa ser verificada nos serviços e ambientes correspondentes.

## Testes

Não foram encontrados arquivos ou diretórios de testes automatizados, nem dependências de teste declaradas no `pyproject.toml`. Portanto, não há comando ou resultado de testes que possa ser documentado como comprovado.

## Segurança e confiabilidade

### Mecanismos existentes

- `PaymentRequest` e `PaymentMethod` validam a estrutura e os tipos dos dados via Pydantic.
- O processamento da mensagem está envolvido em captura ampla de exceções; falhas são impressas e submetidas à política de republicação ou dead letter.
- Mensagens publicadas novamente são persistentes e carregam `x-retry-count`.
- Exchanges e filas são declaradas como duráveis.
- O cliente de pagamento tenta novamente erros de rede, timeout e respostas HTTP de erro do servidor, com backoff exponencial e até três tentativas por processamento.
- `.env` está listado no `.gitignore`.

### Limitações observadas

- O consumidor usa `print` em vez de logging estruturado e inclui o corpo da mensagem na saída; a mensagem pode conter dados pessoais e dados de cartão.
- Os modelos não definem regras adicionais de formato, limites de valor ou mascaramento para os campos de pagamento.
- Credenciais, TLS, autenticação e autorização não são configurados pelo código visível.
- O callback de checkout ocorre depois do `ack`; em caso de falha, a mensagem não é reprocessada. O resultado de erro também não altera a confirmação já feita.
- `PaymentConsumer` cria `httpx.AsyncClient` sem fechamento explícito no ciclo de vida atual.
- A política usa retentativa local HTTP e retentativa da mensagem RabbitMQ; as duas camadas podem multiplicar tentativas.

## Decisões arquiteturais

- **Mensageria para desacoplar a entrada do processamento:** o worker consome uma fila dedicada e depende de um produtor externo. Isso permite processar fora do ciclo da aplicação que originou o checkout, mas exige operação do broker e definição clara de contratos de mensagem.
- **Clientes HTTP separados por serviço:** `PaymentClient` e `CheckoutClient` isolam a construção das requisições externas. A lógica de coordenação permanece em `PaymentConsumer`.
- **Validação por modelos Pydantic:** os campos esperados da mensagem ficam explícitos. A validação é estrutural e não substitui validação de negócio ou proteção de dados sensíveis.
- **Retentativa em duas camadas e dead letter:** o cliente de pagamentos faz até três tentativas por chamada, enquanto o consumidor republica a mensagem até alcançar o limite de dez retentativas indicadas pelo header. Essa combinação favorece recuperação de falhas transitórias, mas amplia o número potencial de chamadas e requer idempotência nos sistemas externos.

## Melhorias futuras

As sugestões abaixo não estão implementadas no repositório:

- Substituir `print` por logging estruturado com mascaramento de dados sensíveis.
- Garantir entrega confiável do resultado do checkout, por exemplo, confirmando a mensagem somente após o callback ou usando fluxo de outbox/idempotência apropriado.
- Definir limites de timeout explícitos, fechar clientes HTTP no encerramento e validar configuração na inicialização.
- Adicionar testes unitários para parsing, retentativas, confirmação/rejeição e integração simulada com os clientes.
- Definir autenticação e TLS de acordo com os requisitos dos serviços e do broker.
- Ajustar o entrypoint empacotado para apontar ao consumidor real, ou remover o comando não funcional.
- Documentar e versionar formalmente o contrato da mensagem e as respostas dos serviços externos.

## Licença e informações adicionais

Não foi identificado arquivo de licença no repositório. Consulte o responsável pelo projeto antes de redistribuí-lo.

### Pontos de consistência identificados

- A descrição e o README anteriores eram placeholders; este documento foi escrito a partir dos módulos e configurações rastreados.
- O comando de console declarado no `pyproject.toml` aponta a `src/payment_consumer/__init__.py`, cuja função `main()` apenas imprime uma mensagem. O consumidor implementado é iniciado por `main.py`.
- `dl_queue` é declarada e vinculada à dead-letter exchange; a configuração da fila principal define a rota de dead letter. Não há consumidor da fila de dead letter neste repositório.
- No caminho de pagamento bem-sucedido, a mensagem RabbitMQ recebe `ack` antes de notificar checkout, de modo que o callback não é repetido junto com a mensagem se falhar.

