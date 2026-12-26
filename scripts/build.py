"""Build data/ from the final Johns Hopkins time series (collection ended 10 March 2023).

Standard library only. Usage: python3 scripts/build.py [folder with the five source CSVs]
Without a folder the files are downloaded from the Johns Hopkins repository.

US counties are written one file a year, because the whole series is over GitHub's 100 MB
limit for one file. us_simplified.csv, us_confirmed.csv and us_deaths.csv are the April 2022
edition, kept unchanged so that old links work; this script does not write them.
"""
import csv
import io
import os
import sys
import urllib.request

BASE = "https://raw.githubusercontent.com/CSSEGISandData/COVID-19/master/csse_covid_19_data/csse_covid_19_time_series/"
# Johns Hopkins stopped collecting recoveries and wrote 0 everywhere from this day
RECOVERED_END = "2021-08-05"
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
    header = ["Date", "Admin2", "Province/State", "Confirmed", "Deaths", "Country/Region"]
    for year in sorted({d[:4] for d in dates}):
        days = [i for i, d in enumerate(dates) if d[:4] == year]
        path = f"data/us-counties-{year}.csv"
        write(path, header, ([dates[i], r[a], r[p], int(r[c0 + i]), int(deaths[r[key]][i]), r[k]] for r in conf for i in days))
        sample(path)


if __name__ == "__main__":
    worldwide()
    us()
