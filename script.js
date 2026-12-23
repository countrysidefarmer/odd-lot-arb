const byId = id => document.getElementById(id);
async function read(path) {
  const response = await fetch(path, {cache: "no-store"});
  if (!response.ok) throw new Error(response.status);
  return response.json();
}

function render(data) {
  byId("offers").replaceChildren();
  byId("last-updated").textContent = data.scanned_at || "Awaiting complete scan";
  let live = 0;
  for (const offer of Object.values(data.offers)) {
    const quote = offer.quotes.at(-1);
    const age = Date.now() - Date.parse(quote?.as_of);
    const terms = offer.terms;
    const fxAge = Date.now() - Date.parse(quote?.fx_as_of);
    const fresh = data.scanned_at && age >= 0 && age <= 60000 && fxAge >= 0 && fxAge <= 300000 &&
      Date.now() < Date.parse(terms?.broker_deadline) && Date.now() < Date.parse(terms?.expiry)
      && offer.classification && offer.scenarios;
    const tr = byId("offers").insertRow();
    const name = tr.insertCell();
    const filing = data.filings[offer.filings[0]];
    const anchor = document.createElement("a");
    anchor.textContent = offer.ticker || filing.cik;
    anchor.href = filing.source_url;
    name.append(anchor);
    let values = [offer.data_quality_flags.join(", ") || offer.lifecycle, "—", "—", "—", "—", "—"];
    if (fresh) {
      const {conservative: lo, potential: hi} = offer.scenarios;
      live++;
      values = [offer.classification.replaceAll("_", " "), quote.ask_usd, lo.cash_eur,
        [lo.price_usd,hi.price_usd].join(" / "), [lo.net_eur,hi.net_eur].join(" / "),
        [lo.annualised_pct,hi.annualised_pct].join(" / ")];
    } else if (offer.classification) values[0] = "Quote or deadline expired";
    for (const value of values) tr.insertCell().textContent = value;
  }
  byId("status").textContent = live ? "Current quotes" : "No verified current pricing";
}

async function refresh() {
  try { render(await read("data/opportunities.json")); }
  catch { byId("offers").replaceChildren(); byId("status").textContent = "Scanner data unavailable"; }
}
refresh();
setInterval(refresh, 5000);
read("data/historical.json").then(report => {
  byId("history").textContent = report.coverage_notes;
  for (const row of report.close_proxies) {
    const item = document.createElement("li");
    item.textContent = row.ticker + " · simulated net before withholding $" + row.pre_withholding_net_usd.toFixed(2);
    byId("examples").append(item);
  }
}).catch(() => { byId("history").textContent = "Historical data unavailable"; });
