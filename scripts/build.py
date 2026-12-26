"""Build data/ from the final Johns Hopkins time series (collection ended 10 March 2023).

Standard library only. Usage: python3 scripts/build.py [folder with the five source CSVs]
Without a folder the files are downloaded from the Johns Hopkins repository.

The three US county files stop at 16 April 2022 because they are close to GitHub's 100 MB
limit for one file. The later days are in data/us_simplified-2022-04-17-to-2023-03-09.csv.
"""
import csv
import io
import os
import sys
import urllib.request

BASE = "https://raw.githubusercontent.com/CSSEGISandData/COVID-19/master/csse_covid_19_data/csse_covid_19_time_series/"
# Johns Hopkins stopped collecting recoveries and wrote 0 everywhere from this day
RECOVERED_END = "2021-08-05"
US_FROM = "2022-04-17"
SAMPLE_BYTES = 2621440
KEY = ["China", "US", "United Kingdom", "Italy", "France", "Germany", "Spain", "Iran"]


def load(name):
    name = f"time_series_covid19_{name}.csv"
    if len(sys.argv) > 1:
        with open(os.path.join(sys.argv[1], name), encoding="utf-8-sig", newline="") as f:
            text = f.read()
    else:
        request = urllib.request.Request(BASE + name, headers={"User-Agent": "datahub-core (+https://github.com/datasets/covid-19)"})
        with urllib.request.urlopen(request, timeout=120) as r:
            text = r.read().decode("utf-8-sig")
    rows = list(csv.reader(io.StringIO(text)))
    return rows[0], rows[1:]


def iso(d):
    m, day, y = d.split("/")
    return f"20{y}-{int(m):02d}-{int(day):02d}"


def write(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)


def sample(path):
    """The page preview reads a short copy of each large file."""
    with open(path, "rb") as f:
        head = f.read(SAMPLE_BYTES)
    with open(path.replace(".csv", "-sample.csv"), "wb") as f:
        f.write(head[: head.rfind(b"\n") + 1])


def worldwide():
    series = {}
    for kind in ("confirmed", "deaths", "recovered"):
        header, rows = load(kind + "_global")
        dates = [iso(d) for d in header[4:]]
        series[kind] = (dates, {(r[1], r[0]): [int(float(v)) for v in r[4:]] for r in rows})
        assert len(series[kind][1]) == len(rows), f"duplicate places in {kind}"
    dates = series["confirmed"][0]
    assert all(s[0] == dates for s in series.values()), "the three files cover different days"
    conf, dead, rec = (series[k][1] for k in ("confirmed", "deaths", "recovered"))
    n = len(dates)
    recovered = lambda values, i: "" if values is None or dates[i] >= RECOVERED_END else values[i]

    rows = []
    for (country, state), c in conf.items():
        r = rec.get((country, state))
        d = dead[(country, state)]
        rows += [[dates[i], country, state, c[i], recovered(r, i), d[i]] for i in range(n)]
    write("data/time-series-19-covid-combined.csv", ["Date", "Country/Region", "Province/State", "Confirmed", "Recovered", "Deaths"], rows)

    def by_country(table):
        out = {}
        for (country, _), v in table.items():
            out[country] = [a + b for a, b in zip(out[country], v)] if country in out else v
        return out

    C, D, R = by_country(conf), by_country(dead), by_country(rec)
    rows = [[dates[i], k, C[k][i], recovered(R[k], i), D[k][i]] for k in sorted(C) for i in range(n)]
    write("data/countries-aggregated.csv", ["Date", "Country", "Confirmed", "Recovered", "Deaths"], rows)
    write("data/key-countries-pivoted.csv", ["Date"] + [k.replace(" ", "_") for k in KEY], [[dates[i]] + [C[k][i] for k in KEY] for i in range(n)])

    total = lambda table, i: sum(v[i] for v in table.values())
    world, rate, before = [], [], None
    for i in range(n):
        c, d = total(C, i), total(D, i)
        world.append([dates[i], c, "" if dates[i] >= RECOVERED_END else total(R, i), d, "" if before is None else (c - before) / before * 100])
        rate.append([dates[i], d / c * 100])
        before = c
    write("data/worldwide-aggregate.csv", ["Date", "Confirmed", "Recovered", "Deaths", "Increase rate"], world)
    write("data/worldwide-mortality-rate.csv", ["Date", "Mortality rate"], rate)
    for f in ("countries-aggregated", "time-series-19-covid-combined"):
        sample(f"data/{f}.csv")


def us():
    ch, conf = load("confirmed_US")
    dh, dead = load("deaths_US")
    c0, d0 = ch.index("1/22/20"), dh.index("1/22/20")
    dates = [iso(d) for d in ch[c0:]]
    assert dates == [iso(d) for d in dh[d0:]]
    key = ch.index("UID")
    deaths = {r[dh.index("UID")]: r[d0:] for r in dead}
    a, p, k = (ch.index(x) for x in ("Admin2", "Province_State", "Country_Region"))
    start = dates.index(US_FROM)

    def cells(first, last):
        for r in conf:
            d = deaths[r[key]]
            for i in range(first, last):
                yield dates[i], r[a], r[p], r[k], int(r[c0 + i]), int(d[i])

    both = ["Date", "Admin2", "Province/State", "Confirmed", "Deaths", "Country/Region"]
    one = ["Admin2", "Date", "Case", "Country/Region", "Province/State"]
    later = f"data/us_simplified-{US_FROM}-to-{dates[-1]}.csv"
    write(later, both, ([d, c, s, x, y, k] for d, c, s, k, x, y in cells(start, len(dates))))
    write("data/us_simplified.csv", both, ([d, c, s, x, y, k] for d, c, s, k, x, y in cells(0, start)))
    write("data/us_confirmed.csv", one, ([c, d, x, k, s] for d, c, s, k, x, y in cells(0, start)))
    write("data/us_deaths.csv", one, ([c, d, y, k, s] for d, c, s, k, x, y in cells(0, start)))
    for path in (later, "data/us_simplified.csv", "data/us_confirmed.csv", "data/us_deaths.csv"):
        assert os.path.getsize(path) < 100 * 1024 * 1024, f"{path} is over GitHub's limit"
        sample(path)


if __name__ == "__main__":
    worldwide()
    us()
