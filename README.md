# Server-Sent Events — Demo Didático

Exemplo completo de **Server-Sent Events (SSE)** com Node.js no servidor e Vanilla JS no browser.  
Sem frameworks, sem bibliotecas externas — apenas APIs nativas.

## Estrutura

```
sse/
├── server.js   → servidor HTTP + endpoint SSE + broadcast
└── index.html  → cliente SSE com EventSource (Vanilla JS)
```

## Como rodar

```bash
# Pré-requisito: Node.js instalado (qualquer versão >= 14)
node server.js
```

Abra o browser em **http://localhost:3000**

## O que testar

### 1. Eventos automáticos (ticker)
Assim que a página carregar, o servidor começa a enviar um evento `ticker` a cada **2 segundos**. Observe o log crescer automaticamente — sem o browser pedir nada.

### 2. Broadcast para múltiplos clientes
Abra **duas ou mais abas** em `http://localhost:3000`.  
Digite uma mensagem e clique em **"Enviar para todos"**.  
O evento chegará em todas as abas simultaneamente.

### 3. Reconexão automática
Com a página aberta, **pare e reinicie o servidor** (`Ctrl+C` → `node server.js`).  
O browser detecta a queda e reconecta sozinho após ~2 segundos (campo `retry` do protocolo).

### 4. Fechamento manual vs. queda de rede
- **"Fechar conexão"** → chama `eventSource.close()`. O browser **não** reconecta (CLOSED).
- **Parar o servidor** → queda de rede. O browser **reconecta automaticamente** (CONNECTING).

### 5. Simulações de eventos
Use os botões do painel para disparar:
- **Alerta** → evento nomeado `alert`
- **Progresso** → 5 eventos `progress` em sequência (demonstra streaming de etapas)
- **Evento com ID** → demonstra o campo `id` e o mecanismo `Last-Event-ID`
- **Multi-linha** → demonstra como múltiplos campos `data:` são concatenados

### 6. Inspeção no DevTools
Na aba **Network** do browser → filtre por `EventStream`:
- Veja a requisição GET `/events` com status `200` e duração crescente
- Aba **EventStream** mostra cada evento SSE parseado
- Aba **Headers** mostra os cabeçalhos `Content-Type: text/event-stream` etc.

### 7. Testar via curl (linha de comando)
```bash
# Conectar ao stream SSE e ver o texto bruto do protocolo
curl -N http://localhost:3000/events

# Enviar um broadcast de outro terminal
curl -X POST http://localhost:3000/broadcast \
     -H "Content-Type: application/json" \
     -d '{"text": "Olá do curl!"}'
```

## Conceitos abordados no código

| Conceito | Onde ver |
|---|---|
| Protocolo `text/event-stream` | Cabeçalhos HTTP em `server.js` |
| Formato `id / event / data / retry` | Função `sendEvent()` em `server.js` |
| Heartbeat com comentário SSE (`:`) | Intervalo em `server.js` |
| `EventSource` API do browser | Função `connectSSE()` em `index.html` |
| `onmessage` vs `addEventListener` | Comentários em `index.html` |
| Estados CONNECTING / OPEN / CLOSED | Handler `onerror` em `index.html` |
| Broadcast (server → N clientes) | `Set clients` + `POST /broadcast` |
| `Last-Event-ID` para replay | Simulação `with-id` |
| Payload multi-linha | Simulação `multiline` |

## SSE vs WebSocket — quando usar cada um

| | SSE | WebSocket |
|---|---|---|
| Direção | Servidor → Cliente | Bidirecional |
| Protocolo | HTTP padrão | Upgrade para `ws://` |
| Reconexão | Automática no browser | Manual |
| Suporte a proxy/firewall | Melhor (é HTTP) | Pode ter problemas |
| Uso ideal | Feeds, notificações, logs, dashboards | Chat, jogos, colaboração em tempo real |
