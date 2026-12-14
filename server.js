const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const UUID = process.env.UUID || '00000000-0000-4000-8000-000000000000';

function vlessLink(domain, remark) {
  return 'vless://' + UUID + '@' + domain + ':443' +
    '?encryption=none&security=tls&sni=' + domain +
    '&type=ws&host=' + domain + '&path=%2Fws#' + encodeURIComponent(remark);
}

function clashProxy(name, domain) {
  return [
    '  - name: "' + name + '"',
    '    type: vless',
    '    server: ' + domain,
    '    port: 443',
    '    uuid: ' + UUID,
    '    udp: false',
    '    tls: true',
    '    servername: ' + domain,
    '    network: ws',
    '    ws-opts:',
    '      path: /ws',
    '      headers:',
    '        Host: ' + domain
  ].join('\n');
}

const server = http.createServer((req, res) => {
  if (req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('ok');
  } else if (req.url === '/clash') {
    const us = process.env.DOMAIN_US || '';
    const sg = process.env.DOMAIN_SG || '';
    const proxies = [];
    const names = [];
    if (us) { proxies.push(clashProxy('美国加利福尼亚机房', us)); names.push('      - "美国加利福尼亚机房"'); }
    if (sg) { proxies.push(clashProxy('新加坡机房', sg)); names.push('      - "新加坡机房"'); }
    const yaml = [
      'mixed-port: 7890',
      'allow-lan: false',
      'mode: rule',
      'log-level: info',
      'ipv6: false',
      '',
      'proxies:',
      proxies.join('\n'),
      '',
      'proxy-groups:',
      '  - name: "节点选择"',
      '    type: select',
      '    proxies:',
      names.join('\n'),
      '      - DIRECT',
      '',
      'rules:',
      '  - MATCH,节点选择',
      ''
    ].join('\n');
    res.writeHead(200, { 'Content-Type': 'text/yaml; charset=utf-8' });
    res.end(yaml);
  } else if (req.url === '/sub') {
    const us = process.env.DOMAIN_US || '';
    const sg = process.env.DOMAIN_SG || '';
    const links = [];
    if (us) links.push(vlessLink(us, '美国加利福尼亚机房'));
    if (sg) links.push(vlessLink(sg, '新加坡机房'));
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end(Buffer.from(links.join('\n')).toString('base64'));
  } else {
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('not found');
  }
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  if (req.url === '/ws') {
    wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
  } else {
    socket.destroy();
  }
});

wss.on('connection', (ws) => {
  let remote = null;
  let headerParsed = false;
  const pending = [];

  const cleanup = () => {
    try { if (remote) remote.destroy(); } catch (e) {}
    try { ws.close(); } catch (e) {}
  };

  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (headerParsed) {
      if (remote && remote.writable) remote.write(buf);
      else pending.push(buf);
      return;
    }
    try {
      if (buf.length < 24 || buf[0] !== 0) { cleanup(); return; }
      const uuid = [...buf.slice(1, 17)]
        .map((b) => b.toString(16).padStart(2, '0')).join('');
      const uuidStr = uuid.slice(0, 8) + '-' + uuid.slice(8, 12) + '-' +
        uuid.slice(12, 16) + '-' + uuid.slice(16, 20) + '-' + uuid.slice(20);
      if (uuidStr.toLowerCase() !== UUID.toLowerCase()) { cleanup(); return; }
      let idx = 17;
      const addonLen = buf[idx]; idx += 1 + addonLen;
      const cmd = buf[idx]; idx += 1;
      const port = (buf[idx] << 8) | buf[idx + 1]; idx += 2;
      const atype = buf[idx]; idx += 1;
      let host = '';
      if (atype === 1) { host = [...buf.slice(idx, idx + 4)].join('.'); idx += 4; }
      else if (atype === 2) {
        const l = buf[idx]; idx += 1;
        host = buf.slice(idx, idx + l).toString(); idx += l;
      } else if (atype === 3) {
        const parts = [];
        for (let i = 0; i < 8; i++) {
          parts.push(((buf[idx + i * 2] << 8) | buf[idx + i * 2 + 1]).toString(16));
        }
        host = parts.join(':'); idx += 16;
      } else { cleanup(); return; }
      if (cmd !== 1 || idx > buf.length) { cleanup(); return; }
      headerParsed = true;
      const payload = buf.slice(idx);
      remote = net.connect(port, host, () => {
        ws.send(Buffer.from([buf[0], 0]));
        if (payload.length > 0) remote.write(payload);
        for (const p of pending) remote.write(p);
        pending.length = 0;
      });
      remote.on('data', (chunk) => {
        if (ws.readyState === ws.OPEN) ws.send(chunk);
      });
      remote.on('error', cleanup);
      remote.on('close', cleanup);
    } catch (e) {
      cleanup();
    }
  });

  ws.on('close', cleanup);
  ws.on('error', cleanup);
});

server.listen(PORT, () => {
  console.log('listening on ' + PORT);
});
