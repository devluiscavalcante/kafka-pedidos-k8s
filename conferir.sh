#!/usr/bin/env bash
# Compara os últimos 9 envios com os 3 recebimentos anteriores à parada
# e todos os recebimentos do novo Pod. Use depois de confirmar o pedido 1009.
set -euo pipefail
cd evidencias

# Remove o horário do kubectl e a palavra PUBLICADO ou RECEBIDO.
sed -n 's/^[^ ]* PUBLICADO //p' producer.log | tail -n 9 > enviados.txt
sed -n 's/^[^ ]* RECEBIDO //p' antes.log | tail -n 3 > recebidos.txt
sed -n 's/^[^ ]* RECEBIDO //p' depois.log >> recebidos.txt

if [[ $(wc -l < enviados.txt) != 9 || $(wc -l < recebidos.txt) != 9 ]]; then
  echo "Verifique os três logs. São esperados 9 envios e 9 recebimentos."
  exit 1
fi
if ! diff -u enviados.txt recebidos.txt; then
  echo "Há diferenças nos eventos recebidos ou na ordem. Confira os logs."
  exit 1
fi
echo "Os 9 eventos coincidem em ordem, conteúdo, tópico, partição e offset."
