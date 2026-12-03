// AutoPipe Plugin: vcf-viewer
// Variant Call Format viewer with colored bases, metadata, and server-side pagination
// Supported extensions: vcf

(function () {
  // ── Inlined BGZF reader (bundled so no extra file fetch is needed) ──
// Shared BGZF streaming reader for AutoPipe text-format viewers.
//
// A .vcf.gz / .bed.gz / .gff.gz file is BGZF: a run of standalone gzip members.
// The /file/ endpoint only returns bytes for ranged requests, so the file is
// pulled in 1 MB chunks, each member inflated on its own (no reliance on
// multi-member DecompressionStream), and handed to the caller line by line.
// One page needs only the leading chunks, so large files never fully download.
//
// Exposes window.AutoPipeBgzf = { lineReader(fileUrl) -> { readLines(n) } }.
// A plain (non-bgzipped) .gz still decodes: DecompressionStream handles the
// single member, and the walk simply stops after it.

(function () {
  if (window.AutoPipeBgzf) return;

  var CHUNK = 1 << 20;

  function rangeFetch(url, start, end) {
    return fetch(url, { headers: { Range: 'bytes=' + start + '-' + end } })
      .then(function (r) {
        if (!r.ok) throw new Error('range request failed: ' + r.status);
        return r.arrayBuffer();
      });
  }

  function inflateMember(bytes) {
    var stream = new Blob([bytes]).stream().pipeThrough(new DecompressionStream('gzip'));
    return new Response(stream).arrayBuffer();
  }

  // Inflate the leading gzip members of `buffer`. Returns the decompressed
  // bytes plus how many compressed bytes were consumed, so the caller knows
  // where the next fetch begins.
  function bgzfInflate(buffer) {
    var view = new DataView(buffer);
    var parts = [];
    var off = 0;

    function step() {
      if (off + 18 > buffer.byteLength) return Promise.resolve(parts);
      if (view.getUint8(off) !== 0x1f || view.getUint8(off + 1) !== 0x8b) {
        return Promise.resolve(parts);
      }
      // BGZF members carry a BC extra subfield with the member length - 1.
      // A plain gzip member has no BC field; fall back to consuming the whole
      // remaining buffer as one member in that case.
      var xlen = view.getUint16(off + 10, true);
      var bsize = -1;
      var p = off + 12;
      var xend = p + xlen;
      while (p + 4 <= xend) {
        var slen = view.getUint16(p + 2, true);
        if (view.getUint8(p) === 66 && view.getUint8(p + 1) === 67) {
          bsize = view.getUint16(p + 4, true) + 1;
          break;
        }
        p += 4 + slen;
      }
      if (bsize <= 0) {
        // Plain gzip (no BC field): inflate the rest as a single member.
        var whole = new Uint8Array(buffer, off);
        return inflateMember(whole).then(function (out) {
          parts.push(new Uint8Array(out));
          off = buffer.byteLength;
          return parts;
        });
      }
      if (off + bsize > buffer.byteLength) return Promise.resolve(parts);
      var member = new Uint8Array(buffer, off, bsize);
      off += bsize;
      return inflateMember(member).then(function (out) {
        parts.push(new Uint8Array(out));
        return step();
      });
    }

    return step().then(function (list) {
      var total = 0;
      list.forEach(function (a) { total += a.length; });
      var merged = new Uint8Array(total);
      var at = 0;
      list.forEach(function (a) { merged.set(a, at); at += a.length; });
      return { data: merged, consumed: off };
    });
  }

  // Sequential reader over the decompressed byte stream. `text` accumulates
  // the inflated tail that has not yet been split into complete lines.
  function lineReader(fileUrl) {
    var st = { coffset: 0, tail: '', eof: false, decoder: new TextDecoder() };

    function refill() {
      if (st.eof) return Promise.resolve(false);
      return rangeFetch(fileUrl, st.coffset, st.coffset + CHUNK - 1)
        .then(function (ab) {
          if (ab.byteLength === 0) { st.eof = true; return false; }
          return bgzfInflate(ab).then(function (res) {
            if (!res.consumed) { st.eof = true; return false; }
            st.coffset += res.consumed;
            if (ab.byteLength < CHUNK) st.eof = true;
            st.tail += st.decoder.decode(res.data, { stream: true });
            return true;
          });
        })
        .catch(function () { st.eof = true; return false; });
    }

    // Read up to `n` complete lines. Fewer means end of file.
    function readLines(n) {
      var out = [];

      function pull() {
        var nl;
        while (out.length < n && (nl = st.tail.indexOf('\n')) >= 0) {
          out.push(st.tail.slice(0, nl));
          st.tail = st.tail.slice(nl + 1);
        }
        if (out.length >= n) return Promise.resolve(out);
        if (st.eof) {
          if (st.tail.length) { out.push(st.tail); st.tail = ''; }
          return Promise.resolve(out);
        }
        return refill().then(pull);
      }
      return pull();
    }

    return { readLines: readLines, state: st };
  }

  window.AutoPipeBgzf = {
    available: typeof DecompressionStream !== 'undefined',
    lineReader: lineReader
  };
})();


  var PAGE_SIZE = 100;
  var _container = null;
  var _metaCache = {};
  var _fileUrl = '';

  // ── Inject scoped styles ──
  var styleId = '__vcf_viewer_style__';
  if (!document.getElementById(styleId)) {
    var style = document.createElement('style');
    style.id = styleId;
    style.textContent =
      '.vcf-viewer { overflow: auto; }' +
      '.vcf-viewer table { width: 100%; border-collapse: collapse; font-size: 13px; table-layout: auto; }' +
      '.vcf-viewer th { background: #f5f5f5; padding: 8px 12px; text-align: left; font-weight: 600; border-bottom: 2px solid #e5e5e5; position: sticky; top: 0; white-space: nowrap; }' +
      '.vcf-viewer td { padding: 6px 12px; border-bottom: 1px solid #f0f0f0; font-family: "SF Mono","Fira Code","Consolas",monospace; font-size: 12px; white-space: nowrap; }' +
      '.vcf-viewer tr:hover td { background: #f0f7ff; }' +
      '.vcf-viewer .vcf-meta { font-size: 12px; color: #666; margin-bottom: 12px; }' +
      '.vcf-viewer .vcf-seq { font-family: "SF Mono",monospace; font-size: 11px; letter-spacing: 1px; }' +
      '.vcf-viewer .base-A { color: #2ecc71; font-weight: 600; }' +
      '.vcf-viewer .base-T { color: #e74c3c; font-weight: 600; }' +
      '.vcf-viewer .base-C { color: #3498db; font-weight: 600; }' +
      '.vcf-viewer .base-G { color: #f39c12; font-weight: 600; }' +
      '.vcf-viewer .vcf-pagination { display: flex; align-items: center; gap: 8px; padding: 10px 0; justify-content: center; font-size: 13px; color: #666; }' +
      '.vcf-viewer .vcf-pagination button { padding: 4px 12px; border: 1px solid #ddd; border-radius: 4px; background: #f8f8f8; cursor: pointer; font-size: 12px; }' +
      '.vcf-viewer .vcf-pagination button:hover { background: #eee; }' +
      '.vcf-viewer .vcf-pagination button:disabled { color: #ccc; cursor: not-allowed; background: #fafafa; }';
    document.head.appendChild(style);
  }

  function colorBases(seq) {
    return seq.replace(/[ATCGN]/gi, function (b) {
      var u = b.toUpperCase();
      if (u === 'A') return '<span class="base-A">' + b + '</span>';
      if (u === 'T') return '<span class="base-T">' + b + '</span>';
      if (u === 'C') return '<span class="base-C">' + b + '</span>';
      if (u === 'G') return '<span class="base-G">' + b + '</span>';
      return b;
    });
  }

  function escapeHtml(str) {
    return str.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  }

  // A .vcf.gz is bgzipped text. Decode it in the browser over /file/ Range
  // requests so it works on servers without bcftools/tabix, and so a large VCF
  // streams a page at a time instead of downloading whole. Plain .vcf still
  // goes through /data/ (grep/sed on the server), and that stays the fallback
  // if the browser lacks DecompressionStream.
  function _isGz(name) {
    return /\.gz$/i.test(name);
  }

  var VCF_COLS = ['CHROM', 'POS', 'ID', 'REF', 'ALT', 'QUAL', 'FILTER', 'INFO', 'FORMAT', 'SAMPLES'];
  var _gzCursor = null;

  // Load the shared BGZF reader from this plugin's own folder, once.
  function _ensureBgzf() {
    if (window.AutoPipeBgzf) return Promise.resolve();
    return new Promise(function (resolve) {
      var s = document.createElement('script');
      s.src = '/plugin/vcf-viewer/bgzf.js';
      s.onload = function () { resolve(); };
      s.onerror = function () { resolve(); }; // fall back to /data/ if it fails
      document.head.appendChild(s);
    });
  }

  async function fetchPage(name, page) {
    if (_isGz(name)) await _ensureBgzf();
    if (_isGz(name) && window.AutoPipeBgzf && window.AutoPipeBgzf.available) {
      try {
        return await _fetchPageGz(name, page);
      } catch (e) {
        // fall through to the server path
      }
    }
    var resp = await fetch(
      '/data/' + encodeURIComponent(name) + '?page=' + page + '&page_size=' + PAGE_SIZE
    );
    return await resp.json();
  }

  async function _fetchPageGz(name, page) {
    var fileUrl = _fileUrl || ('/file/' + encodeURIComponent(name));

    // Reuse the open reader when paging forward; otherwise reopen from the top.
    var reuse = _gzCursor && _gzCursor.name === name && _gzCursor.page === page - 1;
    if (!reuse) {
      var rd = window.AutoPipeBgzf.lineReader(fileUrl);
      var meta = [];
      var cols = VCF_COLS.slice();
      var firstData = null;
      // Consume the header: ## meta lines, then the #CHROM column line. Stop at
      // the first non-# line (a data row) and keep it for the page below.
      while (true) {
        var hl = await rd.readLines(1);
        if (!hl.length) break;
        var line = hl[0];
        if (line.indexOf('##') === 0) { meta.push(line); continue; }
        if (line.charAt(0) === '#') { cols = line.replace(/^#/, '').split('\t'); continue; }
        firstData = line;
        break;
      }
      _gzCursor = { name: name, page: -1, rd: rd, meta: meta, cols: cols,
                    pending: firstData !== null ? [firstData] : [] };
      // Advance to the requested page.
      var toSkip = page * PAGE_SIZE;
      while (toSkip > 0) {
        var taken = _gzCursor.pending.length
          ? _gzCursor.pending.splice(0, Math.min(_gzCursor.pending.length, toSkip))
          : await _gzCursor.rd.readLines(Math.min(toSkip, PAGE_SIZE));
        if (!taken.length) break;
        toSkip -= taken.length;
      }
    }

    var rows = [];
    while (rows.length < PAGE_SIZE) {
      var want = PAGE_SIZE - rows.length;
      var batch = _gzCursor.pending.length
        ? _gzCursor.pending.splice(0, want)
        : await _gzCursor.rd.readLines(want);
      if (!batch.length) break;
      batch.forEach(function (l) { if (l.length) rows.push(l.split('\t')); });
    }
    _gzCursor.page = page;

    return {
      rows: rows,
      // No index is read, so report what has been reached rather than a total.
      total: page * PAGE_SIZE + rows.length,
      page: page,
      page_size: PAGE_SIZE,
      meta: _gzCursor.meta.join('\n'),
      col_headers: _gzCursor.cols
    };
  }

  function renderTable(name, headers, rows, total, page) {
    var totalPages = Math.ceil(total / PAGE_SIZE) || 1;
    var html = '<table><tr>';
    headers.forEach(function (h) {
      html += '<th>' + escapeHtml(h) + '</th>';
    });
    html += '</tr>';
    rows.forEach(function (rec) {
      html += '<tr>';
      rec.forEach(function (val, i) {
        if (headers[i] === 'REF' || headers[i] === 'ALT') {
          html += '<td class="vcf-seq">' + colorBases(escapeHtml(val)) + '</td>';
        } else {
          html += '<td>' + escapeHtml(val) + '</td>';
        }
      });
      html += '</tr>';
    });
    html += '</table>';

    if (totalPages > 1) {
      var safeName = name.replace(/'/g, "\\'");
      html += '<div class="vcf-pagination">';
      html +=
        '<button onclick="window._vcfPluginPaginate(\'' +
        safeName + "'," + (page - 1) + ')"' +
        (page <= 0 ? ' disabled' : '') +
        '>&laquo; Prev</button>';
      html +=
        '<span>Page ' + (page + 1) + ' / ' + totalPages +
        ' (' + total.toLocaleString() + ' rows)</span>';
      html +=
        '<button onclick="window._vcfPluginPaginate(\'' +
        safeName + "'," + (page + 1) + ')"' +
        (page >= totalPages - 1 ? ' disabled' : '') +
        '>Next &raquo;</button>';
      html += '</div>';
    }
    return html;
  }

  async function renderPage(name, page) {
    if (!_container) return;

    if (page > 0) {
      _container.innerHTML = '<div class="ap-loading">Loading...</div>';
    }

    var data = await fetchPage(name, page);
    if (data.error) {
      _container.innerHTML =
        '<div class="vcf-viewer"><p style="color:red">Error: ' + escapeHtml(data.error) + '</p></div>';
      return;
    }

    // Cache metadata from first page
    if (page === 0 && data.meta) {
      _metaCache[name] = { meta: data.meta, col_headers: data.col_headers || [] };
    }
    var cached = _metaCache[name] || {};
    var hdrs = cached.col_headers || [];

    var html = '<div class="vcf-viewer">';
    html += '<p class="vcf-meta">' + (data.total || 0).toLocaleString() + ' variant(s)</p>';

    // Collapsible metadata (## lines)
    if (cached.meta) {
      var metaLines = cached.meta.split('\n');
      html +=
        '<details style="margin-bottom:12px">' +
        '<summary style="cursor:pointer;font-size:13px;color:#666">Show metadata (' +
        metaLines.length + ' lines)</summary>' +
        '<pre style="font-size:11px;color:#888;margin-top:4px;max-height:200px;overflow:auto">' +
        escapeHtml(cached.meta) + '</pre></details>';
    }

    html += renderTable(name, hdrs, data.rows || [], data.total || 0, page);
    html += '</div>';
    _container.innerHTML = html;
  }

  // Global pagination handler
  window._vcfPluginPaginate = function (name, page) {
    if (page < 0) return;
    renderPage(name, page);
  };

  window.AutoPipePlugin = {
    render: function (container, fileUrl, filename) {
      _container = container;
      _fileUrl = fileUrl;
      _gzCursor = null;
      _container.innerHTML = '<div class="ap-loading">Loading...</div>';
      renderPage(filename, 0).catch(function (e) {
        _container.innerHTML =
          '<div class="vcf-viewer"><p style="color:red">Error: ' + e.message + '</p></div>';
      });
    },
    destroy: function () {
      _container = null;
      _metaCache = {};
      delete window._vcfPluginPaginate;
    },
  };
})();
