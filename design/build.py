#!/usr/bin/env python3
"""Builds tokens.css from tokens.json. Run: python3 design/build.py"""
import json, pathlib
D = pathlib.Path(__file__).parent
T = json.loads((D / 'tokens.json').read_text())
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
