// 组装静态站点产物到 dist/，供 EdgeOne Makers（原 EdgeOne Pages）等平台构建部署使用。
// 只拷贝页面实际需要的文件，不包含脚本、历史库与运行日志。
const fs = require('fs');
const path = require('path');

const root = path.join(__dirname, '..');
const out = path.join(root, 'dist');

fs.rmSync(out, { recursive: true, force: true });
fs.mkdirSync(path.join(out, 'data'), { recursive: true });

fs.copyFileSync(path.join(root, 'index.html'), path.join(out, 'index.html'));
for (const name of ['sentiment.js', 'sentiment.json']) {
  fs.copyFileSync(path.join(root, 'data', name), path.join(out, 'data', name));
}

console.log('dist 已生成：index.html, data/sentiment.js, data/sentiment.json');
