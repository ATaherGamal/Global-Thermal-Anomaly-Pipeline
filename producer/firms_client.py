"""NASA FIRMS API client. Talks to NASA only; returns a pandas DataFrame."""
import logging
import os
import time
from io import StringIO

import pandas as pd
import requests

log = logging.getLogger('firms_client')

BASE_URL = 'https://firms.modaps.eosdis.nasa.gov/api/area/csv'
SOURCE = os.getenv('FIRMS_SOURCE', 'VIIRS_SNPP_NRT')
AREA = os.getenv('FIRMS_AREA', '24.5,21.5,37,32')  # west,south,east,north (Egypt)
DAY_RANGE = int(os.getenv('FIRMS_DAY_RANGE', '5'))


class FirmsError(Exception):
    """Raised when the FIRMS API cannot be read after all retries."""


def fetch_fires(retries=3):
    map_key = os.getenv('FIRMS_MAP_KEY')
    if not map_key:
        raise FirmsError('FIRMS_MAP_KEY is not set')
    url = f'{BASE_URL}/{map_key}/{SOURCE}/{AREA}/{DAY_RANGE}'

    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(url, timeout=60)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise FirmsError(f'NASA API returned HTTP {resp.status_code}')
            resp.raise_for_status()
            df = pd.read_csv(StringIO(resp.text))
            if 'latitude' not in df.columns:
                # FIRMS answers with plain text (not CSV) for bad keys or limits.
                raise FirmsError(f'Unexpected response: {resp.text[:200]}')
            log.info('Fetched %d rows from NASA FIRMS', len(df))
            return df
        except (requests.RequestException, FirmsError, pd.errors.ParserError) as e:
            log.warning('Attempt %d/%d failed: %s', attempt, retries, e)
            if attempt == retries:
                raise FirmsError(f'NASA fetch failed after {retries} attempts') from e
            time.sleep(2 ** attempt)
