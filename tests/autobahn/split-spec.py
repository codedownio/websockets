# `wstest` keeps memory from every case until it exits, so this splits the spec
# into groups to run one `wstest` each, and prints their names.

import argparse
import json
import os

SECTIONS = ['1', '2', '3', '4', '5', '6', '7', '9.1', '9.2', '9.3', '9.4',
            '9.5', '9.6', '9.7', '9.8', '10']
# The compression cases use the most memory, so they run a few at a time
COMPRESSION = ['12.1', '12.2', '12.3', '12.4', '12.5',
               '13.1', '13.2', '13.3', '13.4', '13.5', '13.6', '13.7']
CHUNK = 6

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('spec', help='JSON spec to split')
    parser.add_argument('outdir', help='Directory to write the specs to')
    parser.add_argument('reports', help='Directory the reports go to, as wstest sees it')
    options = parser.parse_args()

    with open(options.spec) as f:
        spec = json.load(f)
    excluded = set(spec.get('exclude-cases', []))

    groups = [(section, [section + '.*']) for section in SECTIONS]
    for section in COMPRESSION:
        for start in range(1, 19, CHUNK):
            cases = ['%s.%d' % (section, i) for i in range(start, start + CHUNK)]
            cases = [case for case in cases if case not in excluded]
            if cases:
                groups.append(('%s.%d' % (section, start), cases))

    os.makedirs(options.outdir, exist_ok=True)
    for name, cases in groups:
        group_spec = dict(spec, cases=cases)
        group_spec['outdir'] = options.reports + '/' + name
        with open(os.path.join(options.outdir, name + '.json'), 'w') as f:
            json.dump(group_spec, f)
        print(name)
