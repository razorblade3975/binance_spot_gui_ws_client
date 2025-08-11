let wsClient = null;
let uiManager = null;

document.addEventListener('DOMContentLoaded', () => {
    initializeApp();
});

async function initializeApp() {
    uiManager = new UIManager();
    uiManager.init();
    
    wsClient = new WebSocketClient();
    
    setupWebSocketHandlers();
    setupUIEventHandlers();
    
    await connectToWebSocket();
}

async function connectToWebSocket() {
    try {
        await wsClient.connect();
        uiManager.updateConnectionStatus(true);
        
        fetchStatus();
    } catch (error) {
        console.error('Failed to connect:', error);
        uiManager.updateConnectionStatus(false);
        uiManager.showNotification('Failed to connect to server', 'error');
    }
}

function setupWebSocketHandlers() {
    wsClient.onConnectionChange = (connected) => {
        uiManager.updateConnectionStatus(connected);
        if (connected) {
            uiManager.showNotification('Connected to server', 'success');
            fetchStatus();
        } else {
            uiManager.showNotification('Disconnected from server', 'warning');
        }
    };
    
    wsClient.on('stream_data', (data) => {
        uiManager.addStreamData(data);
    });
    
    wsClient.on('subscription_result', (data) => {
        const responseEditor = document.getElementById('responseEditor');
        responseEditor.value = JSON.stringify(data, null, 2);
        
        if (data.success && data.streams) {
            data.streams.forEach(stream => {
                uiManager.addSubscription(stream);
            });
            uiManager.showNotification(`Subscribed to ${data.streams.length} stream(s)`, 'success');
        } else if (data.error) {
            uiManager.showNotification(data.error, 'error');
        }
        
        uiManager.addToHistory('response', data);
    });
    
    wsClient.on('unsubscription_result', (data) => {
        const responseEditor = document.getElementById('responseEditor');
        responseEditor.value = JSON.stringify(data, null, 2);
        
        if (data.success && data.streams) {
            data.streams.forEach(stream => {
                uiManager.removeSubscription(stream);
            });
            uiManager.showNotification(`Unsubscribed from ${data.streams.length} stream(s)`, 'success');
        } else if (data.error) {
            uiManager.showNotification(data.error, 'error');
        }
        
        uiManager.addToHistory('response', data);
    });
    
    wsClient.on('subscription_list', (data) => {
        const responseEditor = document.getElementById('responseEditor');
        responseEditor.value = JSON.stringify(data, null, 2);
        uiManager.addToHistory('response', data);
    });
    
    wsClient.on('subscription', (data) => {
        const responseEditor = document.getElementById('responseEditor');
        responseEditor.value = JSON.stringify(data, null, 2);
        uiManager.addToHistory('response', data);
    });
    
    wsClient.on('custom_request_result', (data) => {
        const responseEditor = document.getElementById('responseEditor');
        responseEditor.value = JSON.stringify(data, null, 2);
        uiManager.addToHistory('response', data);
    });
    
    wsClient.on('status', (data) => {
        uiManager.showNotification(data.message, data.connected ? 'info' : 'warning');
    });
    
    wsClient.on('error', (data) => {
        uiManager.showNotification(data.message || 'An error occurred', 'error');
        uiManager.addToHistory('error', data);
    });
}

function setupUIEventHandlers() {
    document.getElementById('subscribeBtn').addEventListener('click', () => {
        const symbol = document.getElementById('symbolInput').value.toLowerCase();
        const streamType = document.getElementById('streamType').value;
        const interval = document.getElementById('klineInterval').value;
        
        if (!symbol) {
            uiManager.showNotification('Please enter a symbol', 'warning');
            return;
        }
        
        const subscription = {
            symbol: symbol,
            stream_type: streamType
        };
        
        if (streamType === 'kline') {
            subscription.interval = interval;
        }
        
        wsClient.subscribe([subscription]);
        uiManager.addToHistory('request', { action: 'subscribe', subscriptions: [subscription] });
    });
    
    document.addEventListener('click', (e) => {
        if (e.target.closest('.unsubscribe-btn')) {
            const stream = e.target.closest('.unsubscribe-btn').dataset.stream;
            wsClient.unsubscribe([stream]);
            uiManager.addToHistory('request', { action: 'unsubscribe', streams: [stream] });
        }
    });
    
    document.getElementById('sendRequestBtn').addEventListener('click', () => {
        const requestEditor = document.getElementById('requestEditor');
        try {
            const request = JSON.parse(requestEditor.value);
            wsClient.sendCustomRequest(request);
            uiManager.addToHistory('request', request);
            uiManager.showNotification('Request sent', 'success');
        } catch (error) {
            uiManager.showNotification('Invalid JSON format', 'error');
        }
    });
}

async function fetchStatus() {
    try {
        const response = await fetch('/api/status');
        const status = await response.json();
        
        if (status.active_streams) {
            status.active_streams.forEach(stream => {
                uiManager.addSubscription(stream);
            });
        }
    } catch (error) {
        console.error('Failed to fetch status:', error);
    }
}