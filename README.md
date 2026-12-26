# Pedidos com Kafka no Kubernetes

O que acontece com cinco pedidos enviados enquanto o Consumer está fora do ar?
Neste laboratório, dois Pods independentes permitem acompanhar cada pedido pelo
mesmo `event_id` antes e depois da interrupção. O teste termina com uma comparação
dos registros publicados e recebidos.

| Etapa | Pedidos | O que observar |
|---|---|---|
| Operação normal | 1001 a 1003 | O Producer publica e o Consumer confirma cada pedido. |
| Consumer ausente | 1004 a 1008 | O Kafka confirma os cinco envios. |
| Consumer recriado | 1004 a 1008 | Os cinco pedidos aparecem sem nenhum reenvio. |
| Operação retomada | 1009 | Um novo pedido percorre o fluxo inteiro. |

## 1. Preparar o ambiente

Execute os comandos na raiz deste repositório, em um terminal Bash no WSL com
`kubectl` e acesso ao cluster de treinamento. Confira o contexto antes de alterar recursos.

```bash
kubectl config current-context
kubectl get nodes
kubectl get pods,svc -n kafka-lab
```

**Se já existe o Service `kafka` na porta 9092 em `kafka-lab`**, use o broker existente.
Os Pods `pedidos-producer` e `pedidos-consumer` podem coexistir com os clientes do
exercício anterior. O tópico `pedidos-luis-lab` e o grupo `pedidos-luis-consumer`
devem ficar reservados para este teste. Use um tópico de **uma partição** para comparar a ordem.

**Se o instrutor fornecer outro endpoint**, ajuste `BOOTSTRAP` e `TOPICO` nos dois
[manifestos](manifests/). Se necessário, ajuste o namespace e os comandos também.
O exemplo usa uma conexão sem autenticação em rede de laboratório. Em um Kafka
compartilhado, use apenas o tópico autorizado. Se a criação automática estiver
desativada, o tópico precisa existir antes do primeiro envio.

**Se estiver começando do zero no kind**, execute este bloco apenas no cluster
local sem broker. O [Kafka opcional](local/kafka.yaml) cria o namespace, o Service
e um broker temporário com criação automática de tópicos.

```bash
kubectl apply -f local/kafka.yaml
kubectl wait -n kafka-lab --for=condition=Ready pod/kafka --timeout=180s
```

Mantenha o broker ativo durante todo o teste. O exemplo local não usa disco persistente.
Os Pods precisam baixar as imagens e acessar o PyPI para instalar `kafka-python==2.2.20`
a cada criação. O Python roda dentro deles.

## 2. Apresentar os dois manifestos

- [Producer](manifests/producer.yaml) recebe números de pedidos pelo terminal, gera um UUID por evento e registra `PUBLICADO` após a confirmação do broker.
- [Consumer](manifests/consumer.yaml) lê o JSON, registra `RECEBIDO` e confirma o progresso do grupo com `commit()`. A linha `CONFIRMADO` indica que a confirmação terminou.

```bash
kubectl apply -f manifests/
kubectl wait -n kafka-lab --for=condition=Ready pod/pedidos-producer pod/pedidos-consumer --timeout=180s
kubectl get pods -n kafka-lab
mkdir -p evidencias
```

Se for repetir a apresentação, salve a pasta de evidências anterior com outro
nome antes de prosseguir. O roteiro grava novos arquivos com os mesmos nomes.

Em um **segundo terminal**, acompanhe o Consumer. O comando termina quando o Pod é excluído.

```bash
kubectl logs -n kafka-lab -f pedidos-consumer --timestamps
```

## 3. Enviar os três primeiros pedidos

No primeiro terminal, execute o bloco abaixo. O arquivo especial `/tmp/pedidos` é
um canal local do Producer. O comando `echo` entrega os números ao programa Python,
que publica um evento por número e escreve nos logs do próprio Pod.

```bash
kubectl exec -n kafka-lab pedidos-producer -- sh -c 'echo 1001 1002 1003 > /tmp/pedidos'
kubectl logs -n kafka-lab pedidos-producer --timestamps
```

O envio é assíncrono em relação ao comando do terminal. Se faltarem linhas, repita
somente a consulta de logs. Compare o `event_id`, a partição e o offset do pedido 1001
nos dois terminais. Exemplo de mensagem com dados ilustrativos:

```json
{
  "event_id": "637fd279-9aab-4c31-8ae2-2d104f1ceac1",
  "pedido_id": "1001",
  "produto": "Notebook",
  "quantidade": 1,
  "valor": 3500.0,
  "timestamp": "2026-12-28T17:30:00+00:00"
}
```

## 4. Interromper o consumo e enviar mais cinco pedidos

**Espere ver `CONFIRMADO pedido=1003` desta rodada.** Salve os logs antes de
excluir o Pod. Um Pod independente permanece ausente até ser recriado.

```bash
kubectl logs -n kafka-lab pedidos-consumer --timestamps | tee evidencias/antes.log
kubectl delete pod -n kafka-lab pedidos-consumer --wait=true
kubectl get pods -n kafka-lab
kubectl exec -n kafka-lab pedidos-producer -- sh -c 'echo 1004 1005 1006 1007 1008 > /tmp/pedidos'
kubectl logs -n kafka-lab pedidos-producer --timestamps
```

Confira as cinco linhas `PUBLICADO` até o pedido 1008. Guarde o ID do 1004.
O broker recebeu os pedidos mesmo sem o Consumer.

## 5. Retomar sem reenviar os cinco pedidos

```bash
kubectl apply -f manifests/consumer.yaml
kubectl wait -n kafka-lab --for=condition=Ready pod/pedidos-consumer --timeout=180s
kubectl logs -n kafka-lab -f pedidos-consumer --timestamps
```

O grupo pode levar alguns segundos para retomar o consumo. Compare o ID do pedido
1004 com o que você guardou. O campo `timestamp` no JSON mostra a produção em UTC.
O horário no início da linha mostra quando o Pod registrou o recebimento.

Ao aparecer `CONFIRMADO pedido=1008`, pressione **Ctrl+C** para sair dos logs.
Em seguida, envie o último pedido.

```bash
kubectl exec -n kafka-lab pedidos-producer -- sh -c 'echo 1009 > /tmp/pedidos'
kubectl logs -n kafka-lab -f pedidos-consumer --timestamps
```

Após `CONFIRMADO pedido=1009`, pressione **Ctrl+C** e confira a rodada.

```bash
kubectl logs -n kafka-lab pedidos-producer --timestamps > evidencias/producer.log
kubectl logs -n kafka-lab pedidos-consumer --timestamps > evidencias/depois.log
kubectl get pods -n kafka-lab
bash conferir.sh
```

O [comparador](conferir.sh) verifica os últimos nove envios, os últimos três
recebimentos do primeiro Pod e todos os do segundo. Ele pressupõe uma rodada
completa sem envios extras. Os arquivos `enviados.txt` e `recebidos.txt` ficam
em `evidencias/` para inspeção.

**Conclua com o validador oficial** do laboratório. Execute o comando fornecido
pelo instrutor e mostre a saída com os Pods ativos. O comparador local faz uma
verificação complementar. Confira os nomes exigidos em `requirements.md` e
`acceptance-criteria.md` do material de treinamento, caso haja restrições.

## Como explicar a recuperação

- **Bootstrap** é o endereço inicial usado pelos clientes para descobrir o cluster. No exemplo, o DNS do Kubernetes resolve o Service `kafka` no mesmo namespace.
- **Tópico e partição** organizam os registros. O offset identifica a posição dentro de uma partição. O ID gerado pela aplicação permite rastrear o evento nos dois logs.
- **Grupo e commit** guardam no Kafka a próxima posição de leitura. Se o último offset lido foi 2 e o commit terminou, o grupo retoma em 3. Os números podem ser maiores se o tópico já tiver histórico.
- **Retenção** mantém os eventos disponíveis conforme a política do tópico. O novo Pod reutiliza o mesmo grupo. `earliest` só é usado quando não há um offset válido para retomar.
- **Limite do teste**. Uma queda entre o registro da mensagem e o commit pode causar uma nova leitura. A demonstração verifica a recuperação do Consumer com o broker disponível. Ela não garante processamento único em qualquer falha.

## Se algo sair diferente

| Sintoma | O que verificar |
|---|---|
| Pod sem ficar pronto | Consulte `kubectl describe pod -n kafka-lab pedidos-consumer` e os logs. Confira acesso às imagens e ao PyPI. |
| `NoBrokersAvailable` | Confira Service, namespace, porta e endereço anunciado pelo broker. |
| Mensagens antigas | Confira tópico, grupo e commits. Use os UUIDs da rodada para identificar os pedidos. |
| O Consumer sumiu dos logs | Após a recriação, execute novamente `kubectl logs -f` para o novo Pod. |
| Alteração do YAML recusada | Pods têm campos imutáveis. Para alterar o código, remova e reaplique apenas o manifesto do cliente deste teste, depois de salvar os logs. |

Para encerrar após a apresentação, remova somente os dois clientes com
`kubectl delete -f manifests/`. Isso preserva o namespace e o broker.
