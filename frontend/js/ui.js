class UIManager {
    constructor() {
        this.dataBuffer = [];
        this.maxDataRows = 1000;
        this.isPaused = false;
        this.activeStreams = new Set();
        this.messageCount = 0;
        this.messageRateInterval = null;
        this.lastMessageCount = 0;
        this.requestHistory = [];
        this.maxHistoryItems = 50;
        this.currentFilter = '';
        this.uptimeInterval = null;
        this.connectionStartTime = null;
    }

    init() {
        this.setupEventListeners();
        this.startMessageRateMonitor();
        this.initializeCodeEditors();
    }

    setupEventListeners() {
        document.getElementById('streamType').addEventListener('change', (e) => {
            const intervalContainer = document.getElementById('intervalContainer');
            if (e.target.value === 'kline') {
                intervalContainer.style.display = 'block';
            } else {
                intervalContainer.style.display = 'none';
            }
        });

        document.getElementById('toggleTheme').addEventListener('click', () => {
            document.body.classList.toggle('dark-theme');
            localStorage.setItem('theme', document.body.classList.contains('dark-theme') ? 'dark' : 'light');
        });

        document.getElementById('pauseBtn').addEventListener('click', () => {
            this.togglePause();
        });

        document.getElementById('clearDataBtn').addEventListener('click', () => {
            this.clearData();
        });

        document.getElementById('exportBtn').addEventListener('click', () => {
            this.exportData();
        });

        document.getElementById('requestTemplate').addEventListener('change', (e) => {
            this.loadRequestTemplate(e.target.value);
        });

        document.getElementById('streamFilter').addEventListener('change', (e) => {
            this.currentFilter = e.target.value;
            this.filterData();
        });

        const savedTheme = localStorage.getItem('theme');
        if (savedTheme === 'dark') {
            document.body.classList.add('dark-theme');
        }
    }

    initializeCodeEditors() {
        const requestEditor = document.getElementById('requestEditor');
        const responseEditor = document.getElementById('responseEditor');
        
        requestEditor.value = JSON.stringify({
            method: "SUBSCRIBE",
            params: ["btcusdt@trade"],
            id: 1
        }, null, 2);
    }

    updateConnectionStatus(connected) {
        const statusBadge = document.getElementById('connectionStatus');
        const wsStatus = document.getElementById('wsStatus');
        
        if (connected) {
            statusBadge.className = 'badge bg-success me-3';
            statusBadge.innerHTML = '<i class="fas fa-circle"></i> Connected';
            wsStatus.className = 'text-success';
            wsStatus.textContent = 'Connected';
            this.connectionStartTime = Date.now();
            this.startUptimeCounter();
        } else {
            statusBadge.className = 'badge bg-danger me-3';
            statusBadge.innerHTML = '<i class="fas fa-circle"></i> Disconnected';
            wsStatus.className = 'text-danger';
            wsStatus.textContent = 'Disconnected';
            this.stopUptimeCounter();
        }
    }

    startUptimeCounter() {
        this.stopUptimeCounter();
        this.uptimeInterval = setInterval(() => {
            if (this.connectionStartTime) {
                const uptime = Math.floor((Date.now() - this.connectionStartTime) / 1000);
                document.getElementById('uptime').textContent = this.formatUptime(uptime);
            }
        }, 1000);
    }

    stopUptimeCounter() {
        if (this.uptimeInterval) {
            clearInterval(this.uptimeInterval);
            this.uptimeInterval = null;
        }
        document.getElementById('uptime').textContent = '0s';
    }

    formatUptime(seconds) {
        const hours = Math.floor(seconds / 3600);
        const minutes = Math.floor((seconds % 3600) / 60);
        const secs = seconds % 60;
        
        if (hours > 0) {
            return `${hours}h ${minutes}m ${secs}s`;
        } else if (minutes > 0) {
            return `${minutes}m ${secs}s`;
        } else {
            return `${secs}s`;
        }
    }

    addSubscription(streamName) {
        this.activeStreams.add(streamName);
        this.updateSubscriptionsList();
        this.updateStreamFilter();
        document.getElementById('activeStreams').textContent = this.activeStreams.size;
    }

    removeSubscription(streamName) {
        this.activeStreams.delete(streamName);
        this.updateSubscriptionsList();
        this.updateStreamFilter();
        document.getElementById('activeStreams').textContent = this.activeStreams.size;
    }

    updateSubscriptionsList() {
        const container = document.getElementById('subscriptionsList');
        container.innerHTML = '';
        
        this.activeStreams.forEach(stream => {
            const item = document.createElement('div');
            item.className = 'subscription-item';
            item.innerHTML = `
                <span class="stream-name">${stream}</span>
                <button class="btn btn-sm btn-danger unsubscribe-btn" data-stream="${stream}">
                    <i class="fas fa-times"></i>
                </button>
            `;
            container.appendChild(item);
        });
    }

    updateStreamFilter() {
        const filter = document.getElementById('streamFilter');
        const currentValue = filter.value;
        
        filter.innerHTML = '<option value="">All Streams</option>';
        this.activeStreams.forEach(stream => {
            const option = document.createElement('option');
            option.value = stream;
            option.textContent = stream;
            filter.appendChild(option);
        });
        
        filter.value = currentValue;
    }

    addStreamData(data) {
        if (this.isPaused) return;
        
        this.messageCount++;
        
        const streamName = data.stream;
        const streamData = data.data;
        const timestamp = new Date(data.timestamp || Date.now());
        
        const rowData = {
            timestamp: timestamp,
            stream: streamName,
            data: streamData,
            id: Date.now() + Math.random()
        };
        
        this.dataBuffer.push(rowData);
        
        if (this.dataBuffer.length > this.maxDataRows) {
            this.dataBuffer.shift();
        }
        
        if (!this.currentFilter || this.currentFilter === streamName) {
            this.addDataRow(rowData);
        }
    }

    addDataRow(rowData) {
        const tbody = document.getElementById('dataTableBody');
        const row = tbody.insertRow(0);
        row.className = 'data-row new';
        
        const timeCell = row.insertCell(0);
        timeCell.textContent = rowData.timestamp.toLocaleTimeString();
        
        const streamCell = row.insertCell(1);
        streamCell.innerHTML = `<span class="stream-badge ${this.getStreamTypeClass(rowData.stream)}">${rowData.stream}</span>`;
        
        const dataCell = row.insertCell(2);
        dataCell.className = 'json-viewer';
        dataCell.textContent = JSON.stringify(rowData.data, null, 2);
        
        if (tbody.rows.length > 100) {
            tbody.deleteRow(tbody.rows.length - 1);
        }
        
        setTimeout(() => row.classList.remove('new'), 300);
    }

    getStreamTypeClass(streamName) {
        if (streamName.includes('trade')) return 'trade';
        if (streamName.includes('kline')) return 'kline';
        if (streamName.includes('ticker')) return 'ticker';
        if (streamName.includes('depth')) return 'depth';
        return '';
    }

    filterData() {
        const tbody = document.getElementById('dataTableBody');
        tbody.innerHTML = '';
        
        const filteredData = this.currentFilter 
            ? this.dataBuffer.filter(d => d.stream === this.currentFilter)
            : this.dataBuffer;
        
        filteredData.slice(-100).forEach(rowData => {
            this.addDataRow(rowData);
        });
    }

    togglePause() {
        this.isPaused = !this.isPaused;
        const pauseBtn = document.getElementById('pauseBtn');
        
        if (this.isPaused) {
            pauseBtn.innerHTML = '<i class="fas fa-play"></i> Resume';
            pauseBtn.classList.remove('btn-secondary');
            pauseBtn.classList.add('btn-primary');
        } else {
            pauseBtn.innerHTML = '<i class="fas fa-pause"></i> Pause';
            pauseBtn.classList.remove('btn-primary');
            pauseBtn.classList.add('btn-secondary');
        }
    }

    clearData() {
        this.dataBuffer = [];
        document.getElementById('dataTableBody').innerHTML = '';
        this.messageCount = 0;
    }

    exportData() {
        const data = this.currentFilter 
            ? this.dataBuffer.filter(d => d.stream === this.currentFilter)
            : this.dataBuffer;
        
        const jsonData = JSON.stringify(data, null, 2);
        const blob = new Blob([jsonData], { type: 'application/json' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = `binance_stream_data_${Date.now()}.json`;
        a.click();
        URL.revokeObjectURL(url);
    }

    startMessageRateMonitor() {
        this.messageRateInterval = setInterval(() => {
            const rate = this.messageCount - this.lastMessageCount;
            document.getElementById('messageRate').textContent = rate;
            this.lastMessageCount = this.messageCount;
        }, 1000);
    }

    loadRequestTemplate(template) {
        const editor = document.getElementById('requestEditor');
        let templateData = {};
        
        switch(template) {
            case 'subscribe':
                templateData = {
                    method: "SUBSCRIBE",
                    params: ["btcusdt@trade", "ethusdt@trade"],
                    id: 1
                };
                break;
            case 'unsubscribe':
                templateData = {
                    method: "UNSUBSCRIBE",
                    params: ["btcusdt@trade"],
                    id: 2
                };
                break;
            case 'list':
                templateData = {
                    method: "LIST_SUBSCRIPTIONS",
                    id: 3
                };
                break;
            default:
                return;
        }
        
        editor.value = JSON.stringify(templateData, null, 2);
    }

    addToHistory(type, data) {
        const historyItem = {
            type: type,
            data: data,
            timestamp: new Date()
        };
        
        this.requestHistory.unshift(historyItem);
        if (this.requestHistory.length > this.maxHistoryItems) {
            this.requestHistory.pop();
        }
        
        this.updateHistoryDisplay();
    }

    updateHistoryDisplay() {
        const container = document.getElementById('historyList');
        container.innerHTML = '';
        
        this.requestHistory.forEach(item => {
            const div = document.createElement('div');
            div.className = `history-item ${item.type}`;
            div.innerHTML = `
                <div class="d-flex justify-content-between">
                    <small class="text-muted">${item.timestamp.toLocaleTimeString()}</small>
                    <span class="badge ${item.type === 'request' ? 'bg-primary' : 'bg-success'}">${item.type}</span>
                </div>
                <pre class="json-viewer mt-2">${JSON.stringify(item.data, null, 2)}</pre>
            `;
            container.appendChild(div);
        });
    }

    showNotification(message, type = 'info') {
        console.log(`[${type.toUpperCase()}] ${message}`);
    }
}