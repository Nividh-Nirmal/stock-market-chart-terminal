// --- Global Terminal State ---
let chartsCount = 4; // Default
let activePanes = {}; // Tracks details of each active pane: { id: { paneEl, chart, series, resizeObserver, source, symbol, timeframe, lastPrice } }
let ws = null;
let wsConnected = false;
let wsReconnectTimer = null;

// Default config list for panes 1 to 8
const DEFAULT_PANES_CONFIG = [
    { id: 1, source: 'hyperliquid', symbol: 'BTC', timeframe: '1m' },
    { id: 2, source: 'yfinance', symbol: 'RELIANCE.NS', timeframe: '5m' },
    { id: 3, source: 'hyperliquid', symbol: 'ETH', timeframe: '15m' },
    { id: 4, source: 'yfinance', symbol: 'TCS.NS', timeframe: '1h' },
    { id: 5, source: 'hyperliquid', symbol: 'SOL', timeframe: '1m' },
    { id: 6, source: 'yfinance', symbol: 'INFY.NS', timeframe: '5m' },
    { id: 7, source: 'hyperliquid', symbol: 'ARB', timeframe: '15m' },
    { id: 8, source: 'yfinance', symbol: 'HDFCBANK.NS', timeframe: '1d' }
];

// Available options for dropdowns
const CRYPTO_SYMBOLS = ['BTC', 'ETH', 'SOL', 'ARB', 'OP', 'LINK', 'LTC', 'AVAX', 'SUI', 'APT'];
const STOCK_SYMBOLS = ['RELIANCE.NS', 'TCS.NS', 'INFY.NS', 'HDFCBANK.NS', 'TATAMOTORS.NS', 'ICICIBANK.NS', 'COALINDIA.NS', 'BHARTIARTL.NS', 'SBIN.NS', 'ITC.NS'];
const TIMEFRAMES = ['1m', '5m', '15m', '1h', '4h', '1d'];

// State variables for Custom Symbol Modal
let activeModalPaneId = null;
let modalBackupSymbol = null;

// Initialize on load
document.addEventListener('DOMContentLoaded', () => {
    loadSettings();
    initWebSocket();
    setupGridButtons();
    renderGrid();
    setupModal();
});

// --- Settings Management (localStorage) ---
function loadSettings() {
    const savedCount = localStorage.getItem('chartsCount');
    if (savedCount) {
        chartsCount = parseInt(savedCount, 10);
    }
}

function saveSettings() {
    localStorage.setItem('chartsCount', chartsCount);
    
    // Save state of all panes
    const paneConfigs = [];
    for (let i = 1; i <= 8; i++) {
        // Use existing active pane details if it exists, otherwise fall back to default or cached settings
        const pane = activePanes[i];
        if (pane) {
            paneConfigs.push({
                id: i,
                source: pane.source,
                symbol: pane.symbol,
                timeframe: pane.timeframe
            });
        } else {
            // Retrieve from saved/default config
            const savedConfigs = JSON.parse(localStorage.getItem('paneConfigs') || '[]');
            const matching = savedConfigs.find(c => c.id === i);
            paneConfigs.push(matching || DEFAULT_PANES_CONFIG[i - 1]);
        }
    }
    localStorage.setItem('paneConfigs', JSON.stringify(paneConfigs));
}

function getPaneConfig(id) {
    const savedConfigs = JSON.parse(localStorage.getItem('paneConfigs') || '[]');
    const matching = savedConfigs.find(c => c.id === id);
    return matching || DEFAULT_PANES_CONFIG[id - 1];
}

// --- WebSocket Gateway Client ---
function initWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${protocol}//${window.location.host}/ws`;
    
    console.log(`[WS] Connecting to ${wsUrl}`);
    ws = new WebSocket(wsUrl);
    
    ws.onopen = () => {
        console.log('[WS] Connected to Flask WebSocket backend');
        wsConnected = true;
        updateConnectionStatus(true);
        if (wsReconnectTimer) {
            clearTimeout(wsReconnectTimer);
            wsReconnectTimer = null;
        }
        
        // Re-subscribe all active panes
        Object.keys(activePanes).forEach(id => {
            subscribePaneRealtime(id);
        });
    };
    
    ws.onmessage = (event) => {
        try {
            const data = JSON.parse(event.data);
            const paneId = data.pane_id;
            const tick = data.tick;
            
            const pane = activePanes[paneId];
            if (!pane || pane.symbol.toUpperCase() !== tick.symbol.toUpperCase() || pane.source.toLowerCase() !== tick.source.toLowerCase()) {
                // Ignore mismatched tick updates
                return;
            }
            
            // Throttle chart updates to prevent flickering - max 1 update per 500ms
            const now = Date.now();
            if (now - pane.lastUpdateTime < 500) {
                return;
            }
            pane.lastUpdateTime = now;
            
            // Update chart series
            // Lightweight charts series expects { time: unix_sec, open, high, low, close }
            pane.series.update({
                time: tick.time,
                open: tick.open,
                high: tick.high,
                low: tick.low,
                close: tick.close
            });
            
            // Update volume indicator if enabled
            if (pane.volumeSeries && pane.indicators.volume) {
                pane.volumeSeries.update({
                    time: tick.time,
                    value: tick.volume,
                    color: tick.close >= tick.open ? '#10b98180' : '#ef444480'
                });
            }
            
            // Update ticker UI and flash color
            updateTickerUI(paneId, tick.close, tick.volume);
            
        } catch (e) {
            console.error('[WS] Error handling tick update message', e);
        }
    };
    
    ws.onclose = () => {
        console.warn('[WS] Connection closed. Attempting reconnect in 5s...');
        wsConnected = false;
        updateConnectionStatus(false);
        
        // Retry connection
        if (!wsReconnectTimer) {
            wsReconnectTimer = setTimeout(initWebSocket, 5000);
        }
    };
    
    ws.onerror = (err) => {
        console.error('[WS] Socket error:', err);
        ws.close();
    };
}

function updateConnectionStatus(connected) {
    const badge = document.getElementById('connection-status');
    const label = badge.querySelector('.status-label');
    if (connected) {
        badge.classList.remove('disconnected');
        badge.classList.add('connected');
        label.textContent = 'Live Connected';
    } else {
        badge.classList.remove('connected');
        badge.classList.add('disconnected');
        label.textContent = 'Disconnected';
    }
}

function subscribePaneRealtime(paneId) {
    if (!wsConnected || !ws) return;
    
    const pane = activePanes[paneId];
    if (!pane) return;
    
    console.log(`[WS] Subscribing pane ${paneId} to ${pane.source}:${pane.symbol} (${pane.timeframe})`);
    ws.send(JSON.stringify({
        action: 'subscribe',
        pane_id: paneId,
        source: pane.source,
        symbol: pane.symbol,
        timeframe: pane.timeframe
    }));
    pane.wsSubscribed = true;
}

function unsubscribePaneRealtime(paneId, source, symbol, timeframe) {
    if (!wsConnected || !ws) return;
    
    console.log(`[WS] Unsubscribing pane ${paneId} from ${source}:${symbol} (${timeframe})`);
    ws.send(JSON.stringify({
        action: 'unsubscribe',
        pane_id: paneId,
        source: source,
        symbol: symbol,
        timeframe: timeframe
    }));
}

// --- Grid Construction & Layout ---
function setupGridButtons() {
    const buttons = document.querySelectorAll('.grid-btn');
    buttons.forEach(btn => {
        const count = parseInt(btn.getAttribute('data-count'), 10);
        if (count === chartsCount) {
            btn.classList.add('active');
        }
        
        btn.addEventListener('click', () => {
            if (chartsCount === count) return;
            
            buttons.forEach(b => b.classList.remove('active'));
            btn.classList.add('active');
            
            chartsCount = count;
            saveSettings();
            renderGrid();
        });
    });
}

function renderGrid() {
    const gridContainer = document.getElementById('charts-grid');
    
    // Clear unused active panes and unsubscribe them
    const newPaneIds = Array.from({ length: chartsCount }, (_, i) => i + 1);
    
    Object.keys(activePanes).forEach(idStr => {
        const id = parseInt(idStr, 10);
        if (!newPaneIds.includes(id)) {
            // Clean up pane
            const pane = activePanes[id];
            unsubscribePaneRealtime(id, pane.source, pane.symbol, pane.timeframe);
            if (pane.resizeObserver) {
                pane.resizeObserver.disconnect();
            }
            // Lightweight charts cleanup
            if (pane.chart) {
                pane.chart.remove();
            }
            pane.paneEl.remove();
            delete activePanes[id];
        }
    });
    
    // Update grid container class for responsive CSS rules
    gridContainer.className = `charts-grid grid-${chartsCount}`;
    
    // Create/update panes
    for (let i = 1; i <= chartsCount; i++) {
        if (!activePanes[i]) {
            createChartPane(i, gridContainer);
        } else {
            // Already active, resize to fit new layout
            const pane = activePanes[i];
            const containerEl = pane.paneEl.querySelector('.chart-container');
            if (pane.chart && containerEl) {
                pane.chart.resize(containerEl.clientWidth, containerEl.clientHeight);
            }
        }
    }
}

// Create pane markup and initialize chart
function createChartPane(id, parentEl) {
    const config = getPaneConfig(id);
    
    const paneEl = document.createElement('div');
    paneEl.className = 'chart-pane';
    paneEl.id = `pane-${id}`;
    
    // Compile options for symbols based on default list
    const sourceSelectHtml = `
        <div class="select-wrapper">
            <select class="source-select" data-pane-id="${id}">
                <option value="hyperliquid" ${config.source === 'hyperliquid' ? 'selected' : ''}>Crypto</option>
                <option value="yfinance" ${config.source === 'yfinance' ? 'selected' : ''}>Indian Stocks</option>
            </select>
        </div>
    `;
    
    const symbolSelectHtml = `<div class="select-wrapper"><select class="symbol-select" data-pane-id="${id}"></select></div>`;
    const timeframeSelectHtml = `
        <div class="select-wrapper">
            <select class="timeframe-select" data-pane-id="${id}">
                ${TIMEFRAMES.map(tf => `<option value="${tf}" ${config.timeframe === tf ? 'selected' : ''}>${tf}</option>`).join('')}
            </select>
        </div>
    `;

    const indicatorButtonsHtml = `
        <div class="indicator-buttons">
            <button class="btn-indicator volume-toggle" data-pane-id="${id}" title="Toggle Volume Indicator">📊</button>
        </div>
    `;

    const drawingToolsHtml = `
        <div class="drawing-tools">
            <button class="btn-drawing line-tool" data-pane-id="${id}" title="Draw Line">📍</button>
            <button class="btn-drawing rect-tool" data-pane-id="${id}" title="Draw Rectangle">▭</button>
            <button class="btn-drawing clear-tool" data-pane-id="${id}" title="Clear Drawings">🗑️</button>
        </div>
    `;
    
    paneEl.innerHTML = `
        <div class="pane-controls">
            <span class="pane-title">Pane ${id}</span>
            <div class="pane-selectors">
                ${sourceSelectHtml}
                ${symbolSelectHtml}
                <button class="btn-custom custom-symbol-btn" data-pane-id="${id}">Custom Ticker</button>
                ${timeframeSelectHtml}
                ${indicatorButtonsHtml}
                ${drawingToolsHtml}
            </div>
        </div>
        
        <div class="ticker-bar" id="ticker-${id}">
            <div class="ticker-left">
                <span class="ticker-symbol">-</span>
                <span class="ticker-price">-</span>
                <span class="ticker-change">-</span>
            </div>
            <div class="ticker-right">
                <span class="ticker-vol">Vol: -</span>
            </div>
        </div>
        
        <div class="chart-container">
            <div class="chart-loader" id="loader-${id}">
                <div class="spinner"></div>
                <span>Syncing Market Data...</span>
            </div>
            <div class="chart-error" id="error-${id}" style="display: none;">
                <span class="error-title">Data Fetch Error</span>
                <span class="error-msg">Failed to load chart</span>
                <button class="btn btn-secondary retry-btn" data-pane-id="${id}" style="margin-top: 8px; padding: 4px 10px; font-size: 0.75rem;">Retry</button>
            </div>
            <div class="chart-canvas" id="canvas-${id}" style="width: 100%; height: 100%;"></div>
            <canvas class="drawing-canvas" id="drawing-canvas-${id}" style="position: absolute; top: 0; left: 0; display: none; cursor: crosshair;"></canvas>
        </div>
    `;
    
    parentEl.appendChild(paneEl);
    
    // Store in global state
    const savedIndicators = JSON.parse(localStorage.getItem('paneIndicators') || '{}');
    
    activePanes[id] = {
        paneEl: paneEl,
        source: config.source,
        symbol: config.symbol,
        timeframe: config.timeframe,
        lastPrice: null,
        firstPrice: null,
        wsSubscribed: false,
        lastUpdateTime: 0,
        volumeSeries: null,
        indicators: savedIndicators[id] || { volume: true },
        drawings: [],
        drawingMode: null,
        drawingStart: null,
        isDrawing: false
    };
    
    // Populate symbol options
    populateSymbolDropdown(id);
    
    // Bind change events
    bindPaneEvents(id);
    
    // Initialize TradingView Lightweight Chart
    initTradingViewChart(id);
    
    // Set indicator button active states
    const volumeToggle = paneEl.querySelector('.volume-toggle');
    if (volumeToggle && activePanes[id].indicators.volume) {
        volumeToggle.classList.add('active');
    }
    
    // Load historical candles
    loadChartHistory(id);
}

function populateSymbolDropdown(paneId) {
    const pane = activePanes[paneId];
    const select = pane.paneEl.querySelector('.symbol-select');
    
    const list = pane.source === 'hyperliquid' ? CRYPTO_SYMBOLS : STOCK_SYMBOLS;
    
    let optionsHtml = '';
    
    // If the symbol is not in the default list (e.g. customized), prepend it as an option
    const isCustom = !list.includes(pane.symbol.toUpperCase());
    if (isCustom) {
        optionsHtml += `<option value="${pane.symbol.toUpperCase()}" selected>${pane.symbol.toUpperCase()} (Custom)</option>`;
    }
    
    optionsHtml += list.map(sym => `
        <option value="${sym}" ${(!isCustom && pane.symbol.toUpperCase() === sym) ? 'selected' : ''}>${sym}</option>
    `).join('');
    
    select.innerHTML = optionsHtml;
}

function bindPaneEvents(paneId) {
    const paneEl = activePanes[paneId].paneEl;
    
    const sourceSelect = paneEl.querySelector('.source-select');
    const symbolSelect = paneEl.querySelector('.symbol-select');
    const timeframeSelect = paneEl.querySelector('.timeframe-select');
    const customBtn = paneEl.querySelector('.custom-symbol-btn');
    const retryBtn = paneEl.querySelector('.retry-btn');
    const volumeToggle = paneEl.querySelector('.volume-toggle');
    const lineToolBtn = paneEl.querySelector('.line-tool');
    const rectToolBtn = paneEl.querySelector('.rect-tool');
    const clearToolBtn = paneEl.querySelector('.clear-tool');
    
    sourceSelect.addEventListener('change', (e) => {
        const oldSource = activePanes[paneId].source;
        const oldSymbol = activePanes[paneId].symbol;
        const oldTimeframe = activePanes[paneId].timeframe;
        
        const newSource = e.target.value;
        const defaultSymbol = newSource === 'hyperliquid' ? 'BTC' : 'RELIANCE.NS';
        
        unsubscribePaneRealtime(paneId, oldSource, oldSymbol, oldTimeframe);
        
        activePanes[paneId].source = newSource;
        activePanes[paneId].symbol = defaultSymbol;
        
        populateSymbolDropdown(paneId);
        saveSettings();
        
        loadChartHistory(paneId);
    });
    
    symbolSelect.addEventListener('change', (e) => {
        const oldSource = activePanes[paneId].source;
        const oldSymbol = activePanes[paneId].symbol;
        const oldTimeframe = activePanes[paneId].timeframe;
        
        unsubscribePaneRealtime(paneId, oldSource, oldSymbol, oldTimeframe);
        
        activePanes[paneId].symbol = e.target.value;
        saveSettings();
        
        loadChartHistory(paneId);
    });
    
    timeframeSelect.addEventListener('change', (e) => {
        const oldSource = activePanes[paneId].source;
        const oldSymbol = activePanes[paneId].symbol;
        const oldTimeframe = activePanes[paneId].timeframe;
        
        unsubscribePaneRealtime(paneId, oldSource, oldSymbol, oldTimeframe);
        
        activePanes[paneId].timeframe = e.target.value;
        saveSettings();
        
        loadChartHistory(paneId);
    });
    
    customBtn.addEventListener('click', () => {
        openCustomSymbolModal(paneId);
    });
    
    retryBtn.addEventListener('click', () => {
        loadChartHistory(paneId);
    });

    // Indicator controls
    volumeToggle.addEventListener('click', () => {
        toggleIndicator(paneId, 'volume');
        volumeToggle.classList.toggle('active');
    });

    // Drawing tools
    lineToolBtn.addEventListener('click', () => {
        toggleDrawingMode(paneId, 'line');
        lineToolBtn.classList.toggle('active');
        rectToolBtn.classList.remove('active');
    });

    rectToolBtn.addEventListener('click', () => {
        toggleDrawingMode(paneId, 'rect');
        rectToolBtn.classList.toggle('active');
        lineToolBtn.classList.remove('active');
    });

    clearToolBtn.addEventListener('click', () => {
        clearDrawings(paneId);
    });
}

// --- TradingView Lightweight Chart Configuration ---
function initTradingViewChart(paneId) {
    const pane = activePanes[paneId];
    const container = pane.paneEl.querySelector('.chart-container');
    const canvas = pane.paneEl.querySelector('.chart-canvas');
    
    // Create Chart Instance
    const chart = LightweightCharts.createChart(canvas, {
        layout: {
            background: { type: 'solid', color: '#090a0f' },
            textColor: '#94a3b8',
            fontSize: 11,
            fontFamily: 'Outfit, sans-serif',
        },
        grid: {
            vertLines: { color: '#161922' },
            horzLines: { color: '#161922' },
        },
        crosshair: {
            mode: LightweightCharts.CrosshairMode.Normal,
            vertLine: {
                color: '#3b82f6',
                width: 1,
                style: 2, // dashed
                labelBackgroundColor: '#1e3a8a',
            },
            horzLine: {
                color: '#3b82f6',
                width: 1,
                style: 2,
                labelBackgroundColor: '#1e3a8a',
            },
        },
        rightPriceScale: {
            borderColor: '#1e293b',
            autoScale: true,
        },
        timeScale: {
            borderColor: '#1e293b',
            timeVisible: true,
            secondsVisible: false,
        },
    });
    
    // Add Candlestick Series
    const series = chart.addSeries(LightweightCharts.CandlestickSeries, {
        upColor: '#10b981',
        downColor: '#ef4444',
        borderUpColor: '#10b981',
        borderDownColor: '#ef4444',
        wickUpColor: '#10b981',
        wickDownColor: '#ef4444',
    });
    
    // Add Volume Histogram Series with right scale
    const volumeSeries = chart.addSeries(LightweightCharts.HistogramSeries, {
        color: '#2962FF',
        priceFormat: {
            type: 'volume',
        },
        priceScaleId: 'right-volume',
    });
    
    // Configure the volume price scale
    chart.priceScale('right-volume').applyOptions({
        scaleMargins: {
            top: 0.75,
            bottom: 0.0,
        },
    });
    
    pane.chart = chart;
    pane.series = series;
    pane.volumeSeries = volumeSeries;
    
    // Create a ResizeObserver to automatically resize chart to fit container dimensions
    const resizeObserver = new ResizeObserver((entries) => {
        if (entries.length === 0 || !entries[0].contentRect) return;
        const { width, height } = entries[0].contentRect;
        chart.resize(width, height);
    });
    resizeObserver.observe(container);
    pane.resizeObserver = resizeObserver;
}

// --- Historical Loader (REST) ---
async function loadChartHistory(paneId) {
    const pane = activePanes[paneId];
    if (!pane) return;
    
    const loader = document.getElementById(`loader-${paneId}`);
    const errorEl = document.getElementById(`error-${paneId}`);
    
    loader.style.display = 'flex';
    errorEl.style.display = 'none';
    
    // Reset ticker details initially
    setTickerInitial(paneId);
    
    const url = `/api/history?source=${pane.source}&symbol=${encodeURIComponent(pane.symbol)}&timeframe=${pane.timeframe}`;
    
    try {
        const response = await fetch(url);
        if (!response.ok) {
            const errData = await response.json();
            throw new Error(errData.error || 'Server error fetching history');
        }
        
        const data = await response.json();
        
        if (data.length === 0) {
            throw new Error('No historical data available');
        }
        
        // Populate chart
        pane.series.setData(data);
        
        // Populate volume indicator
        if (pane.volumeSeries && pane.indicators.volume) {
            const volumeData = data.map(candle => ({
                time: candle.time,
                value: candle.volume,
                color: candle.close >= candle.open ? '#10b98180' : '#ef444480'
            }));
            pane.volumeSeries.setData(volumeData);
        }
        
        // Cache initial prices for percentage change calculation
        const firstBar = data[0];
        const lastBar = data[data.length - 1];
        
        pane.firstPrice = firstBar.close;
        pane.lastPrice = lastBar.close;
        
        // Update ticker UI immediately with last bar values
        updateTickerUI(paneId, lastBar.close, lastBar.volume, true);
        
        // Hide loader
        loader.style.display = 'none';
        
        // Subscribe to live updates via WebSocket
        subscribePaneRealtime(paneId);
        
    } catch (e) {
        console.error(`[Chart ${paneId}] Load failed:`, e);
        loader.style.display = 'none';
        errorEl.style.display = 'flex';
        errorEl.querySelector('.error-msg').textContent = e.message;
    }
}

// --- Ticker UI and Flashing ---
function setTickerInitial(paneId) {
    const pane = activePanes[paneId];
    const ticker = document.getElementById(`ticker-${paneId}`);
    
    ticker.querySelector('.ticker-symbol').textContent = pane.symbol.toUpperCase();
    ticker.querySelector('.ticker-price').textContent = 'Loading...';
    ticker.querySelector('.ticker-price').className = 'ticker-price';
    ticker.querySelector('.ticker-change').textContent = '';
    ticker.querySelector('.ticker-vol').textContent = 'Vol: -';
}

function updateTickerUI(paneId, closePrice, volume, isInitial = false) {
    const pane = activePanes[paneId];
    if (!pane) return;
    
    const ticker = document.getElementById(`ticker-${paneId}`);
    const priceEl = ticker.querySelector('.ticker-price');
    const changeEl = ticker.querySelector('.ticker-change');
    const volEl = ticker.querySelector('.ticker-vol');
    
    // Formatting helper based on asset scale
    const formatPrice = (p) => {
        if (p > 1000) return p.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
        if (p > 10) return p.toLocaleString(undefined, { minimumFractionDigits: 3, maximumFractionDigits: 3 });
        return p.toLocaleString(undefined, { minimumFractionDigits: 4, maximumFractionDigits: 4 });
    };
    
    const prevPrice = pane.lastPrice;
    pane.lastPrice = closePrice;
    
    priceEl.textContent = formatPrice(closePrice);
    
    // Calculate percentage change relative to the first visible bar in the loaded history
    if (pane.firstPrice) {
        const changePercent = ((closePrice - pane.firstPrice) / pane.firstPrice) * 100;
        const sign = changePercent >= 0 ? '+' : '';
        changeEl.textContent = `(${sign}${changePercent.toFixed(2)}%)`;
        changeEl.className = `ticker-change ${changePercent >= 0 ? 'text-up' : 'text-down'}`;
    }
    
    // Format volume (compact format like 1.5M, 250K)
    const formatVol = (v) => {
        if (v >= 1e6) return (v / 1e6).toFixed(2) + 'M';
        if (v >= 1e3) return (v / 1e3).toFixed(1) + 'K';
        return Math.round(v).toString();
    };
    volEl.textContent = `Vol: ${formatVol(volume)}`;
    
    // Flashing triggers (only trigger on subsequent ticks, not on initial REST history load)
    if (!isInitial && prevPrice !== null) {
        // Clear old animations
        ticker.classList.remove('flash-green-bg', 'flash-red-bg');
        
        // Trigger reflow to restart css animation
        void ticker.offsetWidth; 
        
        if (closePrice > prevPrice) {
            priceEl.className = 'ticker-price text-up';
            ticker.classList.add('flash-green-bg');
        } else if (closePrice < prevPrice) {
            priceEl.className = 'ticker-price text-down';
            ticker.classList.add('flash-red-bg');
        }
    } else {
        // Default text color on initial/no change
        priceEl.className = 'ticker-price';
    }
}

// --- Custom Symbol Modal ---
function setupModal() {
    const modal = document.getElementById('custom-symbol-modal');
    const cancelBtn = document.getElementById('modal-cancel-btn');
    const saveBtn = document.getElementById('modal-save-btn');
    const input = document.getElementById('custom-symbol-input');
    
    cancelBtn.addEventListener('click', () => {
        closeCustomSymbolModal();
    });
    
    // Save/Apply custom symbol
    saveBtn.addEventListener('click', () => {
        const value = input.value.trim().toUpperCase();
        if (!value) {
            alert('Please enter a valid ticker symbol.');
            return;
        }
        
        const paneId = activeModalPaneId;
        const pane = activePanes[paneId];
        
        if (pane) {
            const oldSource = pane.source;
            const oldSymbol = pane.symbol;
            const oldTimeframe = pane.timeframe;
            
            // Unsubscribe existing websocket feed
            unsubscribePaneRealtime(paneId, oldSource, oldSymbol, oldTimeframe);
            
            // Update state
            pane.symbol = value;
            
            // Re-populate and select the custom symbol in dropdown
            populateSymbolDropdown(paneId);
            
            saveSettings();
            
            // Trigger history fetch & reconnect WS
            loadChartHistory(paneId);
        }
        
        closeCustomSymbolModal();
    });
    
    // Close modal on background click
    modal.addEventListener('click', (e) => {
        if (e.target === modal) {
            closeCustomSymbolModal();
        }
    });
    
    // Handle Enter key in input
    input.addEventListener('keydown', (e) => {
        if (e.key === 'Enter') {
            saveBtn.click();
        }
    });
}

function openCustomSymbolModal(paneId) {
    activeModalPaneId = paneId;
    const pane = activePanes[paneId];
    modalBackupSymbol = pane.symbol;
    
    const modal = document.getElementById('custom-symbol-modal');
    const input = document.getElementById('custom-symbol-input');
    
    input.value = pane.symbol;
    modal.classList.add('show');
    input.focus();
    input.select();
}

function closeCustomSymbolModal() {
    const modal = document.getElementById('custom-symbol-modal');
    modal.classList.remove('show');
    activeModalPaneId = null;
    modalBackupSymbol = null;
}

// --- Indicator Management ---
function toggleIndicator(paneId, indicatorType) {
    const pane = activePanes[paneId];
    if (!pane) return;

    pane.indicators[indicatorType] = !pane.indicators[indicatorType];
    
    if (indicatorType === 'volume') {
        if (pane.volumeSeries) {
            pane.volumeSeries.applyOptions({ visible: pane.indicators.volume });
        }
    }

    // Save indicator preferences
    const savedIndicators = JSON.parse(localStorage.getItem('paneIndicators') || '{}');
    savedIndicators[paneId] = pane.indicators;
    localStorage.setItem('paneIndicators', JSON.stringify(savedIndicators));
}

// --- Drawing Tools Management ---
function toggleDrawingMode(paneId, mode) {
    const pane = activePanes[paneId];
    if (!pane) return;

    if (pane.drawingMode === mode) {
        pane.drawingMode = null;
    } else {
        pane.drawingMode = mode;
    }

    const drawingCanvas = pane.paneEl.querySelector('.drawing-canvas');
    if (drawingCanvas) {
        if (pane.drawingMode) {
            setupDrawingCanvas(paneId);
            drawingCanvas.style.display = 'block';
        } else {
            drawingCanvas.style.display = 'none';
        }
    }
}

function setupDrawingCanvas(paneId) {
    const pane = activePanes[paneId];
    const drawingCanvas = pane.paneEl.querySelector('.drawing-canvas');
    const container = pane.paneEl.querySelector('.chart-container');
    
    if (!drawingCanvas || !container) return;

    // Set canvas size to match container
    drawingCanvas.width = container.offsetWidth;
    drawingCanvas.height = container.offsetHeight;

    const ctx = drawingCanvas.getContext('2d');

    drawingCanvas.addEventListener('mousedown', (e) => {
        if (!pane.drawingMode) return;
        pane.isDrawing = true;
        const rect = drawingCanvas.getBoundingClientRect();
        pane.drawingStart = {
            x: e.clientX - rect.left,
            y: e.clientY - rect.top
        };
    });

    drawingCanvas.addEventListener('mousemove', (e) => {
        if (!pane.isDrawing || !pane.drawingStart) return;
        
        // Clear and redraw all existing drawings
        ctx.clearRect(0, 0, drawingCanvas.width, drawingCanvas.height);
        drawExistingDrawings(ctx, pane);

        const rect = drawingCanvas.getBoundingClientRect();
        const currentX = e.clientX - rect.left;
        const currentY = e.clientY - rect.top;

        ctx.strokeStyle = '#3b82f6';
        ctx.lineWidth = 2;

        if (pane.drawingMode === 'line') {
            ctx.beginPath();
            ctx.moveTo(pane.drawingStart.x, pane.drawingStart.y);
            ctx.lineTo(currentX, currentY);
            ctx.stroke();
        } else if (pane.drawingMode === 'rect') {
            ctx.strokeRect(
                pane.drawingStart.x,
                pane.drawingStart.y,
                currentX - pane.drawingStart.x,
                currentY - pane.drawingStart.y
            );
        }
    });

    drawingCanvas.addEventListener('mouseup', (e) => {
        if (!pane.isDrawing || !pane.drawingStart) return;
        
        pane.isDrawing = false;

        const rect = drawingCanvas.getBoundingClientRect();
        const endX = e.clientX - rect.left;
        const endY = e.clientY - rect.top;

        pane.drawings.push({
            type: pane.drawingMode,
            startX: pane.drawingStart.x,
            startY: pane.drawingStart.y,
            endX: endX,
            endY: endY,
            color: '#3b82f6'
        });

        pane.drawingStart = null;
        
        // Redraw all
        ctx.clearRect(0, 0, drawingCanvas.width, drawingCanvas.height);
        drawExistingDrawings(ctx, pane);
    });

    // Initial draw existing drawings
    ctx.clearRect(0, 0, drawingCanvas.width, drawingCanvas.height);
    drawExistingDrawings(ctx, pane);
}

function drawExistingDrawings(ctx, pane) {
    pane.drawings.forEach(drawing => {
        ctx.strokeStyle = drawing.color;
        ctx.lineWidth = 2;

        if (drawing.type === 'line') {
            ctx.beginPath();
            ctx.moveTo(drawing.startX, drawing.startY);
            ctx.lineTo(drawing.endX, drawing.endY);
            ctx.stroke();
        } else if (drawing.type === 'rect') {
            ctx.strokeRect(
                drawing.startX,
                drawing.startY,
                drawing.endX - drawing.startX,
                drawing.endY - drawing.startY
            );
        }
    });
}

function clearDrawings(paneId) {
    const pane = activePanes[paneId];
    if (!pane) return;

    pane.drawings = [];
    const drawingCanvas = pane.paneEl.querySelector('.drawing-canvas');
    if (drawingCanvas) {
        const ctx = drawingCanvas.getContext('2d');
        ctx.clearRect(0, 0, drawingCanvas.width, drawingCanvas.height);
    }
}

