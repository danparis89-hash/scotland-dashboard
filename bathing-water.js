/* Bathing water section: SEPA's published ratings as a map and list.
   Data comes from data/bathing_water.json, built by preprocess_bathing.py. */
const BathingWater = (() => {
  const RATINGS = ["Excellent", "Good", "Sufficient", "Poor"];
  const LEVEL = { Excellent: 4, Good: 3, Sufficient: 2, Poor: 1 };
  const MEANING = {
    Excellent: "the highest of SEPA's four ratings",
    Good: "the second highest of SEPA's four ratings",
    Sufficient: "which meets the minimum standard",
    Poor: "which is below the minimum standard",
  };
  // SEPA's guide levels for a single sample, in colony forming units per 100 ml
  const LIMITS = { Inland: [1000, 400], other: [500, 200] };
  const FIRST_ROWS = 8;
  const SVGW = 420;

  let root, data, coast, view, sort, rating, query, expanded, active;

  const esc = s => String(s).replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
  const plural = (n, one, many) => `${n} ${n === 1 ? one : many}`;
  const names = list => list.length < 2 ? list.join("") : `${list.slice(0, -1).join(", ")} and ${list[list.length - 1]}`;
  const limits = site => LIMITS[site.medium] || LIMITS.other;
  const over = (site, index) => site.samples.filter(s => s[index + 1] > limits(site)[index]).length;
  const day = iso => new Date(iso + "T12:00:00").toLocaleDateString("en-GB", { day: "numeric", month: "short" });

  function km(aLat, aLng, bLat, bLng) {
    const rad = Math.PI / 180;
    const h = Math.sin((bLat - aLat) * rad / 2) ** 2 +
      Math.cos(aLat * rad) * Math.cos(bLat * rad) * Math.sin((bLng - aLng) * rad / 2) ** 2;
    return 12742 * Math.asin(Math.sqrt(h));
  }

  /* ── What to show ── */
  function mount(el, bathingData, coastline) {
    root = el; data = bathingData; coast = coastline;
    showAll();
  }
  function open(next) {
    view = next; rating = ""; query = ""; expanded = false; active = null;
    sort = view.home ? "near" : view.all ? "worst" : "name";
    render();
  }
  const showAll = () => open({ all: true, sites: data.sites });
  const showArea = (id, label) =>
    open({ label, sites: data.sites.filter(s => s.areas.includes(Number(id))) });
  function showNear(lat, lng, radius, label) {
    const ranked = data.sites.map(s => ({ ...s, dist: km(lat, lng, s.lat, s.lng) })).sort((a, b) => a.dist - b.dist);
    const sites = ranked.filter(s => s.dist <= radius);
    open(sites.length
      ? { label, sites, home: { lat, lng, radius } }
      : { label, sites: ranked.slice(0, 3), home: { lat, lng }, nearest: true });
  }

  /* ── Words ── */
  function lead() {
    const { sites } = view;
    if (!sites.length) return `There are no designated bathing waters in ${esc(view.label)}.`;
    const poor = sites.filter(s => s.rating === "Poor").map(s => esc(s.name));
    const met = sites.length - poor.length;
    if (view.nearest) return `There are no designated bathing waters ${esc(view.label)}. These are the three nearest.`;
    const where = view.all ? "in Scotland" : view.home ? esc(view.label) : `in ${esc(view.label)}`;
    if (sites.length === 1) return `The one designated bathing water ${where} is rated <strong>${sites[0].rating}</strong>.`;
    if (!poor.length) return `All ${sites.length} designated bathing waters ${where} meet the minimum standard.`;
    return `<strong>${met} of the ${sites.length}</strong> designated bathing waters ${where} meet the minimum standard. ${names(poor)} ${poor.length === 1 ? "is" : "are"} rated <strong>Poor</strong>.`;
  }
  function previous(site) {
    const years = Object.keys(site.history).map(Number).filter(y => y < data.season && site.history[y]);
    const year = Math.max(...years);
    return years.length ? { year, rating: site.history[year] } : null;
  }
  function change(site) {
    const was = previous(site);
    if (!was) return "First rating";
    const d = LEVEL[site.rating] - LEVEL[was.rating];
    return d ? `${d > 0 ? "▲ Up" : "▼ Down"} from ${was.rating}` : "No change";
  }

  /* ── Map ── */
  function project() {
    const k = Math.cos(56.7 * Math.PI / 180);
    let box;
    if (view.all || !view.sites.length) {
      box = [-6.55, 54.55, -1.55, 58.8];
    } else {
      const pts = view.sites.map(s => [s.lng, s.lat]);
      const home = view.home;
      if (home) {
        const r = (home.radius || 0) / 111.2;
        pts.push([home.lng - r / k, home.lat - r], [home.lng + r / k, home.lat + r]);
      }
      const xs = pts.map(p => p[0]), ys = pts.map(p => p[1]);
      const cx = (Math.min(...xs) + Math.max(...xs)) / 2, cy = (Math.min(...ys) + Math.max(...ys)) / 2;
      const w = Math.max((Math.max(...xs) - Math.min(...xs)) * k * 1.25, 0.2);
      const h = Math.max((Math.max(...ys) - Math.min(...ys)) * 1.25, 0.2);
      box = [cx - w / 2 / k, cy - h / 2, cx + w / 2 / k, cy + h / 2];
    }
    // Keep the frame between landscape 4:3 and portrait 2:3
    let w = (box[2] - box[0]) * k, h = box[3] - box[1];
    const midX = (box[0] + box[2]) / 2, midY = (box[1] + box[3]) / 2;
    if (h < w * 0.75) h = w * 0.75;
    if (w < h / 1.55) w = h / 1.55;
    const scale = SVGW / w;
    return {
      height: Math.round(h * scale), scale,
      x: lng => (lng - midX) * k * scale + SVGW / 2,
      y: lat => (midY - lat) * scale + h * scale / 2,
    };
  }
  function mapHtml(shown) {
    const p = project();
    let land = "";
    for (const ring of coast) {
      let d = "", inside = false, left = true, right = true, above = true, below = true;
      for (let i = 0; i < ring.length; i += 2) {
        const x = p.x(ring[i]), y = p.y(ring[i + 1]);
        left = left && x < 0; right = right && x > SVGW; above = above && y < 0; below = below && y > p.height;
        d += `${i ? "L" : "M"}${x.toFixed(1)} ${y.toFixed(1)}`;
      }
      inside = !(left || right || above || below);
      if (inside) land += d + "Z";
    }
    const r = view.all ? 5.5 : 8;
    const order = [...shown].sort((a, b) => LEVEL[b.rating] - LEVEL[a.rating]);
    const pins = order.map(s => {
      const x = p.x(s.lng).toFixed(1), y = p.y(s.lat).toFixed(1);
      // Poor is a diamond as well as red, so it does not rely on colour
      const mark = s.rating === "Poor"
        ? `<rect class="bw-dot" x="${-r}" y="${-r}" width="${2 * r}" height="${2 * r}" transform="rotate(45)"/>`
        : `<circle class="bw-dot" r="${r}"/>`;
      return `<g class="bw-pin" data-rating="${s.rating}" data-pin="${s.id}" transform="translate(${x} ${y})"><title>${esc(s.name)}: ${s.rating}</title><circle class="bw-hit" r="12"/>${mark}</g>`;
    }).join("");
    const home = view.home ? `${view.home.radius ? `<circle class="bw-radius" cx="${p.x(view.home.lng)}" cy="${p.y(view.home.lat)}" r="${view.home.radius / 111.2 * p.scale}"/>` : ""}<rect class="bw-home" x="${p.x(view.home.lng) - 6}" y="${p.y(view.home.lat) - 6}" width="12" height="12"/>` : "";
    return `<svg viewBox="0 0 ${SVGW} ${p.height}" role="img" aria-label="Map of the bathing waters listed on this page"><path class="bw-land" d="${land}"/>${home}${pins}<text class="bw-map-label" hidden></text></svg>
      <p class="bw-map-note">${view.home ? "The square marks your postcode. " : ""}Diamonds are rated Poor. Select a marker to open its results.</p>`;
  }

  /* ── List ── */
  function shownSites() {
    const q = query.trim().toLowerCase();
    const list = view.sites.filter(s => (!rating || s.rating === rating) && (!q || s.name.toLowerCase().includes(q)));
    const byName = (a, b) => a.name.localeCompare(b.name);
    const by = {
      near: (a, b) => a.dist - b.dist,
      name: byName,
      worst: (a, b) => LEVEL[a.rating] - LEVEL[b.rating] || byName(a, b),
      best: (a, b) => LEVEL[b.rating] - LEVEL[a.rating] || byName(a, b),
    };
    return list.sort(by[sort]);
  }
  function years(site) {
    const out = [];
    for (let y = data.firstYear; y <= data.season; y++) out.push([y, site.history[y] || ""]);
    return out;
  }
  // Samples where either bacteria count was above SEPA's guide level
  function highLine(site) {
    if (!site.samples.length) return "";
    const [ec, ie] = limits(site);
    const high = site.samples.filter(s => s[1] > ec || s[2] > ie).length;
    return `<span class="bw-sub">${high || "None"} of ${site.samples.length} samples had high bacteria in ${data.season}</span>`;
  }
  function rowHtml(site) {
    const dist = site.dist === undefined ? "" : `${site.dist < 10 ? site.dist.toFixed(1) : Math.round(site.dist)} km away · `;
    const spark = years(site).map(([, r]) => `<i data-rating="${r}" style="height:${r ? LEVEL[r] * 5 : 2}px"></i>`).join("");
    return `<li class="bw-item" data-site="${site.id}">
      <button type="button" class="bw-head" aria-expanded="false" aria-controls="bw-open-${site.id}">
        <span class="bw-title">${esc(site.name)}<span class="bw-sub">${dist}${change(site)}</span>${highLine(site)}</span>
        <span class="bw-spark" aria-hidden="true">${spark}</span>
        <span class="bw-tag" data-rating="${site.rating}">${site.rating}</span>
        <span class="bw-chev" aria-hidden="true">▶</span>
      </button>
      <div class="bw-open" id="bw-open-${site.id}" hidden></div>
    </li>`;
  }

  /* ── One bathing water ── */
  const keyHtml = () => `<div class="bw-key">${RATINGS.map(r => `<span class="bw-tag" data-rating="${r}">${r}</span>`).join("")}</div>`;

  function chartHtml(site, index, title) {
    const limit = limits(site)[index];
    const W = 300, H = 150, L = 38, B = 20, T = 8;
    const start = Date.UTC(data.season, 4, 10), end = Date.UTC(data.season, 8, 22);
    const x = iso => L + (Date.parse(iso) - start) / (end - start) * (W - L - 6);
    const y = v => T + (1 - Math.log10(Math.max(v, 10) / 10) / 3) * (H - T - B);
    const grid = [10, 100, 1000, 10000].map(v => `<line class="bw-grid" x1="${L}" x2="${W}" y1="${y(v)}" y2="${y(v)}"/><text x="${L - 5}" y="${y(v) + 4}" text-anchor="end">${v.toLocaleString("en-GB")}</text>`).join("");
    const months = [5, 6, 7, 8].map(m => `<text x="${x(`${data.season}-0${m + 1}-01`)}" y="${H - 4}" text-anchor="middle">${["", "", "", "", "", "Jun", "Jul", "Aug", "Sep"][m]}</text>`).join("");
    const dots = site.samples.filter(s => s[index + 1] !== null).map(s => {
      const v = s[index + 1];
      return `<circle class="bw-s${v > limit ? " over" : ""}" cx="${x(s[0]).toFixed(1)}" cy="${y(Math.min(v, 10000)).toFixed(1)}" r="${v > limit ? 5.5 : 4.5}"><title>${day(s[0])}: ${v.toLocaleString("en-GB")}</title></circle>`;
    }).join("");
    const high = over(site, index);
    return `<figure class="bw-chart"><figcaption><b>${title}</b>${high ? `${high} of ${site.samples.length} samples` : "No samples"} above the guide level of ${limit.toLocaleString("en-GB")}</figcaption>
      <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${title}, ${data.season} samples. ${high} of ${site.samples.length} were above ${limit}.">${grid}${months}<line class="bw-limit" x1="${L}" x2="${W}" y1="${y(limit)}" y2="${y(limit)}"/>${dots}</svg></figure>`;
  }

  function detailHtml(site) {
    const was = previous(site);
    const diff = was ? LEVEL[site.rating] - LEVEL[was.rating] : 0;
    let html = `<p>SEPA rates ${esc(site.name)} <strong>${site.rating}</strong> for ${data.season + 1}, ${MEANING[site.rating]}.${was ? (diff ? ` It was ${was.rating} the year before.` : " That is the same as the year before.") : " This is its first rating."}</p>`;
    if (site.note) html += `<p class="bw-note">${esc(site.note)}</p>`;

    const rated = years(site).filter(([, r]) => r);
    if (rated.length > 1) {
      html += `<h3>Rating at the end of each season</h3><div class="bw-years">${years(site).map(([y, r]) => `<div class="bw-year" data-rating="${r}" title="${y}: ${r || "no rating"}"><i style="height:${r ? LEVEL[r] * 14 : 3}px"></i><span aria-hidden="true">${y}</span><span class="sr-only">${y}: ${r || "no rating"}</span></div>`).join("")}</div>${keyHtml()}`;
      if (!site.history[2020]) html += `<p class="bw-quiet">SEPA did not calculate ratings in 2020 because Covid reduced sampling.</p>`;
    }

    if (site.samples.length) {
      const [ec, ie] = limits(site);
      html += `<h3>Bacteria in the ${data.season} season</h3><div class="bw-charts">${chartHtml(site, 0, "E. coli")}${chartHtml(site, 1, "Intestinal enterococci")}</div>
        <p class="bw-quiet">Colonies per 100 ml, with the guide level as a dashed line. Each grid line is ten times the one below. Above the guide level, SEPA treats a single sample as a sign of low water quality. Ratings use four seasons of samples, so one high result does not decide them.</p>
        <details><summary>See all ${site.samples.length} samples as a table</summary><div class="bw-scroll"><table class="bw-table"><thead><tr><th scope="col">Date</th><th scope="col">E. coli</th><th scope="col">Enterococci</th></tr></thead><tbody>${[...site.samples].reverse().map(s => `<tr><td>${day(s[0])}</td>${[[s[1], ec], [s[2], ie]].map(([v, l]) => `<td${v > l ? ' class="over"' : ""}>${v === null ? "–" : v.toLocaleString("en-GB")}</td>`).join("")}</tr>`).join("")}</tbody></table></div></details>`;
    }

    // Seasons before this one come from SEPA's data download, which adds litter and sewage debris
    const past = Object.entries(site.seasons).filter(([y]) => Number(y) < data.season).map(([y, v]) => [y, ...v]);
    const table = [...past, ...(site.samples.length ? [[data.season, site.samples.length, over(site, 0), over(site, 1), null, null]] : [])].reverse();
    if (table.length) {
      const cell = (v, warn) => v === null ? "<td>–</td>" : `<td${warn && v ? ' class="over"' : ""}>${v}</td>`;
      html += `<h3>Season by season</h3><div class="bw-scroll"><table class="bw-table bw-seasons"><thead><tr><th scope="col" rowspan="2">Season</th><th scope="col" rowspan="2">Samples</th><th scope="colgroup" colspan="2">Above guide level</th><th scope="colgroup" colspan="2">Debris seen</th></tr><tr><th scope="col">E. coli</th><th scope="col">Enterococci</th><th scope="col">Litter</th><th scope="col">Sewage</th></tr></thead><tbody>${table.map(([y, n, ec, ie, l, s]) => `<tr><td>${y}</td><td>${n}</td>${cell(ec, true)}${cell(ie, true)}${cell(l)}${cell(s, true)}</tr>`).join("")}</tbody></table></div><p class="bw-quiet">Numbers of samples, leaving out any SEPA discounted when setting ratings. Litter and sewage counts include traces.${table.some(r => r[4] === null) ? ` SEPA's results pages do not give them for ${data.season}.` : ""}</p>`;
    }
    const base = "https://bathingwaters.sepa.org.uk";
    html += `<div class="bw-links"><a href="${base}/locations-and-results/results/?location=${site.id}" target="_blank" rel="noopener">SEPA results</a><a href="${base}/profiles/profile?location=${site.id}" target="_blank" rel="noopener">Pollution risks and beach profile</a></div>`;
    return html;
  }

  /* ── Rendering and events ── */
  function render() {
    const counts = Object.fromEntries(RATINGS.map(r => [r, view.sites.filter(s => s.rating === r).length]));
    const many = view.sites.length > 1 && !view.nearest;
    root.className = "bw";
    root.innerHTML = `
      <p class="bw-lead" role="status">${lead()}${view.all ? "" : ' <button type="button" class="bw-back">Show all of Scotland</button>'}</p>
      ${many ? `<div class="bw-ratings" role="group" aria-label="Filter by rating">${RATINGS.map(r => `<button type="button" class="bw-rating" data-rating="${r}" aria-pressed="false"${counts[r] ? "" : " disabled"}><span class="bw-rating-n">${counts[r]}</span><span class="bw-rating-name">${r}</span></button>`).join("")}</div>` : ""}
      ${view.sites.length ? `<div class="bw-body"><div class="bw-map"></div><div>
        ${view.sites.length > FIRST_ROWS ? `<div class="bw-tools"><label>Find a bathing water<input type="search" class="field-input bw-find" placeholder="e.g. Portobello" autocomplete="off"></label>
        <label>Sort by<select class="field-input bw-sort">${view.home ? '<option value="near">Nearest</option>' : ""}<option value="name">Name</option><option value="worst">Lowest rating first</option><option value="best">Highest rating first</option></select></label></div>` : ""}
        <p class="bw-hint">The small bars show each year's rating since ${data.firstYear}. Select a bathing water for its results.</p>
        <ul class="bw-list"></ul><div class="bw-foot"></div></div></div>` : ""}
      <p class="bw-season">Ratings are set after each season and apply to the next one. During the season, 15 May to 15 September, <a href="https://bathingwaters.sepa.org.uk/predictions/" target="_blank" rel="noopener">SEPA publishes daily predictions</a> for some beaches. It advises against bathing during heavy rain and for one to three days after.</p>`;
    const on = (sel, type, fn) => root.querySelector(sel)?.addEventListener(type, fn);
    on(".bw-back", "click", () => root.dispatchEvent(new CustomEvent("bw-show-all", { bubbles: true })));
    on(".bw-find", "input", e => { query = e.target.value; renderList(); });
    on(".bw-sort", "change", e => { sort = e.target.value; renderList(); });
    root.querySelectorAll(".bw-rating").forEach(b => b.addEventListener("click", () => {
      rating = rating === b.dataset.rating ? "" : b.dataset.rating;
      root.querySelectorAll(".bw-rating").forEach(o => o.setAttribute("aria-pressed", String(o.dataset.rating === rating)));
      renderList();
    }));
    if (!view.sites.length) return;
    if (root.querySelector(".bw-sort")) root.querySelector(".bw-sort").value = sort;
    const map = root.querySelector(".bw-map");
    map.onclick = e => { const pin = e.target.closest("[data-pin]"); if (pin) openSite(pin.dataset.pin); };
    map.onmouseover = e => { const pin = e.target.closest("[data-pin]"); highlight(pin ? pin.dataset.pin : active); };
    map.onmouseleave = () => highlight(active);
    const list = root.querySelector(".bw-list");
    list.onclick = e => { const head = e.target.closest(".bw-head"); if (head) toggle(head.closest(".bw-item")); };
    list.onmouseover = e => { const item = e.target.closest(".bw-item"); if (item) highlight(item.dataset.site); };
    list.onmouseleave = () => highlight(active);
    renderList();
    if (view.sites.length === 1) toggle(root.querySelector(".bw-item"), true);
  }

  function renderList() {
    const shown = shownSites();
    const cut = !expanded && !query && !rating && shown.length > FIRST_ROWS + 2;
    active = null;
    root.querySelector(".bw-list").innerHTML = (cut ? shown.slice(0, FIRST_ROWS) : shown).map(rowHtml).join("");
    const foot = root.querySelector(".bw-foot");
    foot.innerHTML = cut ? `<button type="button" class="bw-more">Show all ${shown.length}</button>`
      : shown.length ? "" : '<p class="bw-none">No bathing waters match.</p>';
    foot.querySelector(".bw-more")?.addEventListener("click", () => {
      expanded = true; renderList();
      root.querySelectorAll(".bw-head")[FIRST_ROWS].focus({ preventScroll: true });
    });
    root.querySelector(".bw-map").innerHTML = mapHtml(shown);
  }

  function toggle(item, force) {
    const head = item.querySelector(".bw-head"), panel = item.querySelector(".bw-open");
    const openNow = force ?? head.getAttribute("aria-expanded") !== "true";
    if (openNow && !panel.innerHTML) panel.innerHTML = detailHtml(view.sites.find(s => String(s.id) === item.dataset.site));
    head.setAttribute("aria-expanded", String(openNow));
    panel.hidden = !openNow;
    active = openNow ? item.dataset.site : null;
    highlight(active);
  }
  function openSite(id) {
    let item = root.querySelector(`[data-site="${id}"]`);
    if (!item) { expanded = true; renderList(); item = root.querySelector(`[data-site="${id}"]`); }
    toggle(item, true);
    item.querySelector(".bw-head").focus({ preventScroll: true });
    item.scrollIntoView({ block: "nearest", behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth" });
  }
  function highlight(id) {
    root.querySelectorAll(".is-active").forEach(el => el.classList.remove("is-active"));
    const label = root.querySelector(".bw-map-label");
    const pin = id && root.querySelector(`[data-pin="${id}"]`);
    if (!pin) { label.textContent = ""; return; }
    pin.classList.add("is-active");
    root.querySelector(`[data-site="${id}"]`)?.classList.add("is-active");
    const [x, y] = pin.getAttribute("transform").match(/[\d.-]+/g).map(Number);
    const right = x > SVGW / 2;
    label.removeAttribute("hidden");
    label.textContent = view.sites.find(s => String(s.id) === id).name;
    label.setAttribute("x", right ? x - 14 : x + 14);
    label.setAttribute("y", y + 4);
    label.setAttribute("text-anchor", right ? "end" : "start");
  }

  /* ── About page: ratings across Scotland each year ── */
  function nationHtml(bathingData) {
    let html = '<div class="bw-nation">';
    for (let y = bathingData.season; y >= bathingData.firstYear; y--) {
      const rated = bathingData.sites.filter(s => s.history[y]);
      if (!rated.length) { html += `<div class="bw-nation-row"><b>${y}</b><span>No ratings, because Covid reduced sampling</span></div>`; continue; }
      html += `<div class="bw-nation-row"><b>${y}</b><div class="bw-nation-bar">${RATINGS.map(r => {
        const n = rated.filter(s => s.history[y] === r).length;
        return n ? `<span data-rating="${r}" style="flex:${n}" title="${y}: ${n} ${r}"><span class="sr-only">${r} </span>${n}</span>` : "";
      }).join("")}</div></div>`;
    }
    return html + "</div>" + keyHtml();
  }

  return { mount, showAll, showArea, showNear, nationHtml };
})();
