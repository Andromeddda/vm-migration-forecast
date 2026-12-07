"""Check research notebooks without depending on the local trace archive."""
from pathlib import Path
import os
import tempfile

import nbformat
from nbclient import NotebookClient

from vmforecast.settings import Settings

NOTEBOOKS = Path(__file__).resolve().parents[1] / 'notebooks'
SYNTHETIC_NOTEBOOK = '03_benchmark_and_reports.ipynb'


def main():
    cfg = Settings.load()
    with tempfile.TemporaryDirectory(prefix='notebook-smoke-', dir=cfg.data) as temp:
        os.environ['VMFORECAST_DATA_DIR'] = str(Path(temp) / 'data')
        os.environ['VMFORECAST_RUNS_DIR'] = str(Path(temp) / 'runs')
        for path in sorted(NOTEBOOKS.glob('*.ipynb')):
            book = nbformat.read(path, as_version=4)
            if path.name == SYNTHETIC_NOTEBOOK:
                NotebookClient(book, timeout=600, kernel_name='python3',
                               resources={'metadata': {'path': str(NOTEBOOKS)}}).execute()
                print(path.name, 'executed')
            else:
                for i, cell in enumerate(book.cells, 1):
                    if cell.cell_type == 'code':
                        compile(cell.source, f'{path.name}:{i}', 'exec')
                print(path.name, 'syntax checked; execution requires local trace')


if __name__ == '__main__':
    main()
