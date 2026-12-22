#!/usr/bin/env python3
"""Builds from tokens.json, app.css, core.js, app.js and components.js:
  tokens.css, mockup.html          the clickable mockup (one file, fonts inside)
  system/project/                  the design system, ready to publish
Run: python3 build.py"""
import base64, json, pathlib, shutil
D = pathlib.Path(__file__).parent
rd = lambda p: (D / p).read_text()
T = json.loads(rd('tokens.json'))
themes = [t['id'] for t in T['color']['themes']]
css = []
def face(f, src): return "@font-face{font-family:'%s';src:url(%s) format('woff2');font-weight:%s;font-display:swap;unicode-range:%s}" % (f['family'], src, f['weight'], f['unicodeRange'])
for th in themes:
    sel = ':root' if th == themes[0] else f'[data-theme={th}]'
    v = [f"--{t['name']}:{t['value'][th]}" for fam in ('color', 'shadow') for t in T[fam]['tokens']]
    css.append(f"{sel}{{color-scheme:{th};{';'.join(v)}}}")
v = [f"--{t['name']}:{t['value']}" for fam in ('spacing', 'radius', 'size') for t in T[fam]['tokens']]
v += [f"--font-{k}:{s}" for k, s in T['type']['families'].items()]
css.append(':root{' + ';'.join(v) + '}')
tokens = '/* generated from tokens.json by build.py */\n' + '\n'.join(css) + '\n'
(D / 'tokens.css').write_text(tokens + '\n'.join(face(f, f['file']) for f in T['type']['fonts']) + '\n')
core, app, comp, style = rd('core.js'), rd('app.js'), rd('components.js'), rd('app.css')
inline = '\n'.join(face(f, 'data:font/woff2;base64,' + base64.b64encode((D / f['file']).read_bytes()).decode()) for f in T['type']['fonts'])
html = rd('index.html')
html = html.replace('<link rel="stylesheet" href="tokens.css">\n<link rel="stylesheet" href="app.css">', '<style>\n' + inline + '\n' + tokens + style + '</style>')
html = html.replace('<script src="core.js"></script>\n<script src="app.js"></script>', '<script>\n' + core + app + '</script>')
assert 'src="app.js"' not in html and 'href="app.css"' not in html
(D / 'mockup.html').write_text(html)
# --- design system
P = D / 'system/project'
shutil.rmtree(P, ignore_errors=True)
shutil.copytree(D / 'system/src', P)
(P / 'fonts').mkdir()
for f in T['type']['fonts']: shutil.copy(D / f['file'], P / f['file'])
shutil.copy(D / 'tokens.json', P / 'tokens.json')
names = ['Button', 'IconButton', 'Icon', 'BrokerIcon', 'Input', 'Select', 'SearchField', 'Tabs', 'Status', 'Tag', 'KeyValue', 'Payload', 'SideNav', 'Panel', 'DataTable', 'MessageTable', 'CircuitFlow', 'FlowSteps', 'PublishBar', 'EmptyState']
header = json.dumps({'format': 4, 'namespace': 'MQ', 'components': [{'name': n} for n in names if (P / 'components' / n).is_dir()]})
shell = '<div id="mock" role="toolbar" aria-label="Mockup controls"></div><div id="app"></div><dialog></dialog><div id="toast" role="status"></div>'
bundle = f"""/* @ds-bundle: {header} */
(function(){{
{core}
{comp}
// Mounts the clickable mockup on one screen: opts = route, height, set. set(S) adjusts its state before the first draw.
function mountApp(opts){{
window.MQDOCK_EMBED=opts;document.body.className="mq-app";document.body.style.height=(opts.height||900)+"px";document.body.innerHTML={json.dumps(shell)};
{app}
}}
window.MQ={{{','.join(names)},mountApp}};
}})();
"""
assert '</script' not in bundle and '<!--' not in bundle
(P / 'components/bundle.js').write_text(bundle)
(P / 'components/bundle.css').write_text(style)
print('built', len(html) // 1024, 'KB mockup,', sum(1 for f in P.rglob('*') if f.is_file()), 'system files')
