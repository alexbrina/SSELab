/**
 * =============================================================================
 * SERVER-SENT EVENTS (SSE) — Servidor Node.js (sem frameworks ou libs externas)
 * =============================================================================
 *
 * O QUE É SSE?
 * ─────────────
 * Server-Sent Events é um padrão W3C que permite ao SERVIDOR enviar dados para
 * o CLIENTE de forma contínua, sobre uma conexão HTTP comum e persistente.
 *
 * DIFERENÇA ENTRE SSE, POLLING E WEBSOCKET:
 * ──────────────────────────────────────────
 *   Polling        → Cliente pergunta ao servidor a cada X segundos (ineficiente)
 *   Long-polling   → Cliente pergunta, servidor "segura" a resposta até ter dado
 *   SSE            → Servidor empurra dados quando quiser (unidirecional: server → client)
 *   WebSocket      → Canal bidirecional full-duplex (server ↔ client)
 *
 *   Use SSE quando a comunicação é majoritariamente do servidor para o cliente:
 *   feeds de notícias, dashboards, logs em tempo real, preços de ações, etc.
 *   Use WebSocket quando o cliente também precisa enviar dados frequentemente.
 *
 * COMO FUNCIONA O PROTOCOLO SSE:
 * ────────────────────────────────
 *   1. O cliente faz uma requisição HTTP GET normal ao endpoint SSE.
 *   2. O servidor responde com Content-Type: text/event-stream.
 *   3. Em vez de fechar a conexão após a resposta, o servidor a mantém aberta.
 *   4. O servidor escreve "eventos" no stream a qualquer momento.
 *   5. O cliente lê e processa cada evento assim que chegam.
 *   6. Se a conexão cair, o browser reconecta automaticamente.
 *
 * FORMATO DO STREAM (text/event-stream):
 * ────────────────────────────────────────
 *   Cada evento é um bloco de linhas "campo: valor" separado por \n\n
 *
 *   Campos disponíveis:
 *     id: <string>        → ID único do evento (para reconexão com replay)
 *     event: <string>     → Nome do evento (default: "message")
 *     data: <string>      → Conteúdo (pode repetir para múltiplas linhas)
 *     retry: <ms>         → Quantos ms o cliente deve esperar antes de reconectar
 *
 *   Linhas que começam com ':' são comentários — úteis como heartbeat.
 *
 *   Exemplos:
 *     data: olá mundo\n\n                          ← evento simples
 *     event: ping\ndata: ok\n\n                    ← evento nomeado
 *     id: 42\nevent: update\ndata: {"x":1}\n\n     ← com ID e JSON
 *     : keep-alive\n\n                             ← heartbeat (ignorado pelo browser)
 *
 * CABEÇALHOS HTTP NECESSÁRIOS:
 * ─────────────────────────────
 *   Content-Type: text/event-stream   → Identifica o protocolo SSE
 *   Cache-Control: no-cache           → Impede cache intermediário
 *   Connection: keep-alive            → Mantém a conexão TCP aberta
 *   X-Accel-Buffering: no             → Desabilita buffer em proxies Nginx
 *
 * =============================================================================
 */

'use strict';

const http = require('http'); // Módulo HTTP nativo do Node.js
const fs   = require('fs');   // Para servir o arquivo HTML
const path = require('path'); // Para construir caminhos de arquivo

const PORT = 3000;

// ─── Estado global do servidor ───────────────────────────────────────────────

/**
 * Conjunto de todos os objetos `res` (Response) SSE ativos.
 * Cada client conectado tem seu próprio objeto `res`. Mantemos todos aqui para
 * poder fazer "broadcast": enviar o mesmo evento para todos de uma vez.
 */
const clients = new Set();

/**
 * Contador global de IDs de eventos.
 * O campo `id` serve para que, ao reconectar, o browser envie o cabeçalho
 * `Last-Event-ID` com o último ID recebido. O servidor pode usar isso para
 * reenviar eventos que o cliente perdeu durante a desconexão.
 */
let eventIdCounter = 0;

// ─── Servidor HTTP ────────────────────────────────────────────────────────────

const server = http.createServer((req, res) => {

  // Loga cada requisição recebida para fins didáticos
  console.log(`[${new Date().toLocaleTimeString('pt-BR')}] ${req.method} ${req.url}`);

  // ===========================================================================
  // ROTA: GET /events — O endpoint SSE propriamente dito
  // ===========================================================================
  // Qualquer cliente (browser, curl, etc.) pode conectar aqui como SSE.
  // A conexão ficará aberta indefinidamente até que o cliente feche ou caia a rede.

  if (req.method === 'GET' && req.url === '/events') {

    // ── Cabeçalhos HTTP obrigatórios para SSE ─────────────────────────────────
    //
    //  text/event-stream  → Instrui o browser a tratar a resposta como SSE.
    //                        Sem isso, o EventSource lança um erro de rede.
    //
    //  no-cache           → Garante que nenhum proxy ou CDN vai armazenar em
    //                        cache ou "agregar" as respostas antes de enviar.
    //
    //  keep-alive         → Instrui o TCP a manter a conexão aberta. Com HTTP/2
    //                        isso é implícito; com HTTP/1.1 é necessário declarar.
    //
    //  X-Accel-Buffering  → Diretiva específica do Nginx. Sem esse header, o
    //                        Nginx pode acumular dados e enviar em lotes, quebrando
    //                        a entrega em tempo real.
    //
    //  Access-Control-Allow-Origin
    //                     → CORS: permite que páginas de outras origens conectem.
    //                        Em produção, restrinja ao domínio da sua aplicação.

    res.writeHead(200, {
      'Content-Type':                'text/event-stream',
      'Cache-Control':               'no-cache',
      'Connection':                  'keep-alive',
      'X-Accel-Buffering':           'no',
      'Access-Control-Allow-Origin': '*',
    });

    // Registra este cliente no conjunto de conexões ativas
    clients.add(res);
    console.log(`[SSE] ✔ Cliente conectado   | Total online: ${clients.size}`);

    // ── Evento inicial: informa o cliente que a conexão foi aceita ────────────
    sendEvent(res, {
      event: 'connected',
      data: {
        message:       'Conexão SSE estabelecida com sucesso!',
        clientsOnline: clients.size,
        serverTime:    new Date().toISOString(),
      },
    });

    // ---- Instrução de retry ─────────────────────────────────────────────────
    // Podemos dizer ao browser quanto tempo (em ms) esperar antes de tentar
    // reconectar automaticamente quando a conexão cair. O padrão do browser é
    // geralmente 3000ms. Aqui definimos explicitamente 2 segundos.
    //
    // Formato: "retry: <milissegundos>\n\n"
    res.write('retry: 2000\n\n');

    // ── Heartbeat periódico ───────────────────────────────────────────────────
    // Problema: proxies, firewalls e balanceadores de carga frequentemente fecham
    // conexões HTTP que ficam ociosas por muito tempo (30s, 60s, 120s...).
    // Solução: enviar periodicamente um "comentário" SSE — linha começando com ':'.
    // O browser recebe o dado mas NÃO dispara nenhum evento (comentários são ignorados).
    // Isso mantém a conexão "viva" na visão dos intermediários de rede.

    const heartbeatInterval = setInterval(() => {
      // ": texto\n\n" é a sintaxe de comentário do protocolo text/event-stream
      res.write(': heartbeat\n\n');
      // console.log('[SSE] ♥ heartbeat enviado'); // descomente para debugar
    }, 15_000); // a cada 15 segundos

    // ── Limpeza quando o cliente desconecta ───────────────────────────────────
    // O evento 'close' é disparado quando:
    //   - O usuário fecha a aba ou navega para outra página
    //   - O JavaScript chama eventSource.close()
    //   - A conexão de rede cai

    req.on('close', () => {
      clearInterval(heartbeatInterval); // Para o heartbeat para não vazar recursos
      clients.delete(res);              // Remove do conjunto de clientes ativos
      console.log(`[SSE] ✘ Cliente desconectado | Total online: ${clients.size}`);
    });

    // IMPORTANTE: não chamamos res.end() aqui.
    // A conexão permanece aberta. É isso que torna o SSE possível.
    return;
  }

  // ===========================================================================
  // ROTA: OPTIONS /* — CORS Preflight
  // ===========================================================================
  // Navegadores enviam uma requisição OPTIONS antes de POSTs cross-origin.
  // Precisamos responder com os cabeçalhos CORS corretos.

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin':  '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
    });
    res.end();
    return;
  }

  // ===========================================================================
  // ROTA: POST /broadcast — Envia uma mensagem para TODOS os clientes SSE
  // ===========================================================================
  // Demonstra o conceito de "broadcast": o servidor recebe um POST de qualquer
  // origem (ex: outro serviço, um botão na UI) e distribui o evento para todos
  // os clientes SSE conectados.

  if (req.method === 'POST' && req.url === '/broadcast') {
    res.setHeader('Access-Control-Allow-Origin', '*');

    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      try {
        const payload = JSON.parse(body);

        // Itera sobre todos os clientes conectados e envia o evento
        clients.forEach(clientRes => {
          sendEvent(clientRes, {
            event: 'broadcast',
            data: {
              ...payload,
              sentAt: new Date().toISOString(),
            },
          });
        });

        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
          ok:         true,
          recipients: clients.size,
          message:    `Evento enviado para ${clients.size} cliente(s)`,
        }));
      } catch {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'JSON inválido no body' }));
      }
    });
    return;
  }

  // ===========================================================================
  // ROTA: POST /simulate — Simula eventos específicos para demonstração
  // ===========================================================================
  // Permite acionar tipos diferentes de eventos via botão na UI.

  if (req.method === 'POST' && req.url === '/simulate') {
    res.setHeader('Access-Control-Allow-Origin', '*');

    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      try {
        const { type } = JSON.parse(body);
        simulateEvent(type);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: true, simulated: type }));
      } catch {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'JSON inválido' }));
      }
    });
    return;
  }

  // ===========================================================================
  // ROTA: GET /* — Servir arquivos estáticos (somente index.html neste exemplo)
  // ===========================================================================

  if (req.method === 'GET') {
    const filePath = path.join(
      __dirname,
      req.url === '/' ? 'index.html' : req.url
    );

    fs.readFile(filePath, (err, data) => {
      if (err) {
        res.writeHead(404, { 'Content-Type': 'text/plain' });
        res.end(`404 — Arquivo não encontrado: ${req.url}`);
        return;
      }

      const mimeMap = {
        '.html': 'text/html; charset=utf-8',
        '.js':   'text/javascript',
        '.css':  'text/css',
        '.json': 'application/json',
      };
      const mime = mimeMap[path.extname(filePath)] || 'text/plain';
      res.writeHead(200, { 'Content-Type': mime });
      res.end(data);
    });
    return;
  }

  res.writeHead(405);
  res.end('Método não permitido');
});

// =============================================================================
// FUNÇÃO: sendEvent — Formata e escreve um evento SSE em uma conexão
// =============================================================================
/**
 * Serializa um evento no formato text/event-stream e o escreve na resposta HTTP.
 *
 * Estrutura de um evento SSE:
 *
 *   id: <id>\n
 *   event: <nome>\n
 *   data: <payload>\n
 *   \n                ← linha vazia obrigatória — sinaliza fim do evento
 *
 * Regras importantes:
 *   - Cada campo termina com \n  (LF, não CRLF)
 *   - O evento termina com \n\n  (linha extra em branco)
 *   - Se data contiver quebras de linha, cada linha deve ser prefixada com "data: "
 *   - Apenas "data:" é obrigatório; os demais campos são opcionais
 *
 * @param {http.ServerResponse} res   - Objeto de resposta HTTP da conexão do cliente
 * @param {object}              opts
 * @param {string}              [opts.event] - Nome do evento (default: "message")
 * @param {*}                   opts.data    - Payload (objetos são serializados em JSON)
 * @param {string|number}       [opts.id]    - ID do evento (gerado automaticamente se omitido)
 */
function sendEvent(res, { event, data, id } = {}) {
  eventIdCounter++;
  const eventId = (id !== undefined) ? id : eventIdCounter;

  // Monta o bloco de texto do evento campo a campo
  let message = '';

  // Campo `id`: ao reconectar, o browser envia este valor no header
  // "Last-Event-ID", permitindo que o servidor retransmita eventos perdidos.
  message += `id: ${eventId}\n`;

  // Campo `event`: quando presente, o EventSource só entrega este evento em
  // listeners registrados com addEventListener('<nome>', handler).
  // Quando ausente, o evento chega no handler onmessage.
  if (event) {
    message += `event: ${event}\n`;
  }

  // Campo `data`: sempre string. Objetos são convertidos para JSON.
  // Se o valor contiver \n, cada linha deve ser prefixada com "data: ".
  const dataStr = typeof data === 'object'
    ? JSON.stringify(data)
    : String(data);

  // Garante que quebras de linha no payload não quebrem o protocolo
  const dataLines = dataStr.split('\n');
  dataLines.forEach(line => { message += `data: ${line}\n`; });

  // Linha vazia: delimitador de fim de evento (OBRIGATÓRIO pelo protocolo)
  message += '\n';

  // Escreve no stream HTTP sem fechar a conexão
  res.write(message);
}

// =============================================================================
// EVENTOS PERIÓDICOS: demonstra o push automático do servidor
// =============================================================================

/**
 * TICKER — enviado a cada 2 segundos para todos os clientes.
 * Simula um feed de atualização em tempo real (ex: preço de ativo, status, etc).
 */
setInterval(() => {
  if (clients.size === 0) return; // Não faz nada se não há ninguém conectado

  clients.forEach(clientRes => {
    sendEvent(clientRes, {
      event: 'ticker',
      data: {
        time:          new Date().toLocaleTimeString('pt-BR'),
        timestamp:     Date.now(),
        clientsOnline: clients.size,
      },
    });
  });
}, 2_000);

// =============================================================================
// SIMULAÇÕES DE EVENTOS — acionadas via POST /simulate
// =============================================================================
/**
 * Cada tipo de evento demonstra um aspecto diferente do protocolo SSE ou
 * um caso de uso comum em aplicações reais.
 */
function simulateEvent(type) {
  switch (type) {

    // Notificação de alerta: evento nomeado personalizado
    case 'alert':
      broadcast('alert', {
        level:   'warning',
        message: '⚠️ Manutenção programada em 5 minutos!',
        code:    'MAINT_001',
      });
      break;

    // Progresso de tarefa longa: simula 5 etapas de processamento
    case 'progress': {
      let step = 0;
      const total = 5;
      const timer = setInterval(() => {
        step++;
        broadcast('progress', { step, total, percent: Math.round((step / total) * 100) });
        if (step >= total) {
          clearInterval(timer);
          broadcast('progress-done', { message: 'Processamento concluído!' });
        }
      }, 800);
      break;
    }

    // Dado com ID alto: demonstra o campo `id` e o mecanismo de Last-Event-ID
    case 'with-id':
      sendEventToAll({
        event: 'custom-id',
        id:    9999,
        data: {
          message: 'Este evento tem id=9999. Ao reconectar, o browser enviará Last-Event-ID: 9999',
        },
      });
      break;

    // Payload multi-linha: demonstra como "data:" lida com quebras de linha
    case 'multiline':
      sendEventToAll({
        event: 'multiline',
        data:  'linha 1\nlinha 2\nlinha 3',
      });
      break;

    default:
      console.warn(`[simulate] Tipo desconhecido: ${type}`);
  }
}

/** Envia um evento para todos os clientes usando a função sendEvent */
function sendEventToAll(opts) {
  clients.forEach(clientRes => sendEvent(clientRes, opts));
}

/** Atalho para broadcast simples */
function broadcast(event, data) {
  sendEventToAll({ event, data });
}

// =============================================================================
// INICIA O SERVIDOR
// =============================================================================
server.listen(PORT, () => {
  console.log('');
  console.log('══════════════════════════════════════════════════');
  console.log('  Servidor SSE rodando!');
  console.log(`  Abra: http://localhost:${PORT}`);
  console.log('');
  console.log(`  Endpoint SSE:   GET  http://localhost:${PORT}/events`);
  console.log(`  Broadcast:      POST http://localhost:${PORT}/broadcast`);
  console.log(`  Simular evento: POST http://localhost:${PORT}/simulate`);
  console.log('══════════════════════════════════════════════════');
  console.log('');
});
