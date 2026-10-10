/**
 * AEGIS Control Plane Dashboard Frontend Logic
 * Real-time monitoring, auto-refresh (5s), Chart.js visualization, and timeline auditing.
 */

(function () {
    'use strict';

    const REFRESH_INTERVAL_MS = 5000;
    let refreshTimer = null;
    let countdownInterval = null;
    let nextRefreshTime = Date.now() + REFRESH_INTERVAL_MS;

    // Rolling queue depth samples for Chart.js line chart
    const queueHistory = {
        labels: [],
        data: []
    };
    const MAX_QUEUE_HISTORY_POINTS = 20;

    // Chart.js instances
    let queueChart = null;
    let statusChart = null;

    // Cached state
    let cachedWorkers = [];
    let cachedTimeline = [];
    let activeTimelineFilter = 'ALL';

    // DOM Elements
    const elements = {
        clusterHealthBadge: document.getElementById('cluster-health-badge'),
        clusterHealthText: document.getElementById('cluster-health-text'),
        refreshProgressBar: document.getElementById('refresh-progress-bar'),
        btnRefresh: document.getElementById('btn-refresh'),
        lastUpdatedTime: document.getElementById('last-updated-time'),
        dbHealthBadge: document.getElementById('db-health-badge'),
        redisHealthBadge: document.getElementById('redis-health-badge'),
        oldestQueuedVal: document.getElementById('oldest-queued-val'),

        // Overview Cards
        valTotalWorkflows: document.getElementById('val-total-workflows'),
        pillWfRunning: document.getElementById('pill-wf-running'),
        pillWfCompleted: document.getElementById('pill-wf-completed'),
        pillWfFailed: document.getElementById('pill-wf-failed'),

        valQueueDepth: document.getElementById('val-queue-depth'),
        valActiveWorkers: document.getElementById('val-active-workers'),
        valTotalWorkers: document.getElementById('val-total-workers'),
        pillWorkersHealth: document.getElementById('pill-workers-health'),

        valDeadLetter: document.getElementById('val-dead-letter'),
        tasksTotalSub: document.getElementById('tasks-total-sub'),

        // Breakdowns
        priorityList: document.getElementById('priority-list'),
        typeList: document.getElementById('type-list'),

        // Workers
        workerCountBadge: document.getElementById('worker-count-badge'),
        workerSearchInput: document.getElementById('worker-search-input'),
        workerTableBody: document.getElementById('worker-table-body'),

        // Timeline
        timelineList: document.getElementById('timeline-list'),
        timelineFilters: document.getElementById('timeline-filters'),

        // Footer
        footerHeartbeatText: document.getElementById('footer-heartbeat-text')
    };

    // Initialize application
    function init() {
        initCharts();
        setupEventListeners();
        fetchDashboardData();
        startAutoRefreshLoop();
    }

    function setupEventListeners() {
        if (elements.btnRefresh) {
            elements.btnRefresh.addEventListener('click', () => {
                fetchDashboardData();
                resetCountdown();
            });
        }

        if (elements.workerSearchInput) {
            elements.workerSearchInput.addEventListener('input', (e) => {
                renderWorkerTable(filterWorkers(e.target.value));
            });
        }

        if (elements.timelineFilters) {
            elements.timelineFilters.addEventListener('click', (e) => {
                const button = e.target.closest('.filter-pill');
                if (!button) return;

                elements.timelineFilters.querySelectorAll('.filter-pill').forEach(btn => btn.classList.remove('active'));
                button.classList.add('active');

                activeTimelineFilter = button.dataset.filter || 'ALL';
                renderTimeline(filterTimeline(activeTimelineFilter));
            });
        }
    }

    // Chart.js Initializers
    function initCharts() {
        if (typeof Chart === 'undefined') {
            console.warn('Chart.js not loaded, skipping chart initialization');
            return;
        }

        // Configure Chart.js defaults for sleek dark mode
        Chart.defaults.color = '#94a3b8';
        Chart.defaults.font.family = 'Inter, sans-serif';

        // 1. Queue Depth Line Chart
        const queueCtx = document.getElementById('queueHistoryChart');
        if (queueCtx) {
            queueChart = new Chart(queueCtx, {
                type: 'line',
                data: {
                    labels: queueHistory.labels,
                    datasets: [{
                        label: 'Queued Tasks',
                        data: queueHistory.data,
                        borderColor: '#38bdf8',
                        backgroundColor: 'rgba(56, 189, 248, 0.1)',
                        borderWidth: 2,
                        pointBackgroundColor: '#38bdf8',
                        pointBorderColor: '#0a0d14',
                        pointHoverRadius: 5,
                        tension: 0.35,
                        fill: true
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    plugins: {
                        legend: { display: false },
                        tooltip: {
                            backgroundColor: '#161e30',
                            borderColor: '#2e3c59',
                            borderWidth: 1,
                            titleColor: '#ffffff',
                            bodyColor: '#38bdf8'
                        }
                    },
                    scales: {
                        x: {
                            grid: { color: 'rgba(255, 255, 255, 0.04)' },
                            ticks: { maxTicksLimit: 6 }
                        },
                        y: {
                            beginAtZero: true,
                            grid: { color: 'rgba(255, 255, 255, 0.04)' },
                            ticks: { precision: 0 }
                        }
                    }
                }
            });
        }

        // 2. Task Status Doughnut Chart
        const statusCtx = document.getElementById('statusDoughnutChart');
        if (statusCtx) {
            statusChart = new Chart(statusCtx, {
                type: 'doughnut',
                data: {
                    labels: ['Succeeded', 'Running', 'Queued', 'Pending', 'Failed', 'Dead Letter'],
                    datasets: [{
                        data: [0, 0, 0, 0, 0, 0],
                        backgroundColor: [
                            '#10b981', // Succeeded
                            '#3b82f6', // Running
                            '#f59e0b', // Queued
                            '#8b5cf6', // Pending
                            '#ef4444', // Failed
                            '#f43f5e'  // Dead Letter
                        ],
                        borderWidth: 2,
                        borderColor: '#0f172a'
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    cutout: '72%',
                    plugins: {
                        legend: {
                            position: 'bottom',
                            labels: {
                                boxWidth: 12,
                                padding: 12,
                                color: '#94a3b8',
                                font: { size: 11 }
                            }
                        }
                    }
                }
            });
        }
    }

    // Main Fetch Cycle
    async function fetchDashboardData() {
        const timestamp = new Date().toLocaleTimeString();
        if (elements.lastUpdatedTime) {
            elements.lastUpdatedTime.textContent = timestamp;
        }

        try {
            // Concurrent fetch of all dashboard and health endpoints
            const [statsRes, workersRes, queueRes, timelineRes, healthRes] = await Promise.all([
                fetch('/api/v1/dashboard/stats').then(r => r.ok ? r.json() : null).catch(() => null),
                fetch('/api/v1/dashboard/workers').then(r => r.ok ? r.json() : null).catch(() => null),
                fetch('/api/v1/dashboard/queue').then(r => r.ok ? r.json() : null).catch(() => null),
                fetch('/api/v1/dashboard/timeline?limit=50').then(r => r.ok ? r.json() : null).catch(() => null),
                fetch('/api/v1/health/ready').then(r => r.ok ? r.json() : null).catch(() => null)
            ]);

            updateHealthStatus(healthRes);
            if (statsRes) updateOverviewStats(statsRes, timestamp);
            if (queueRes) updateQueueDetails(queueRes);
            if (workersRes) {
                cachedWorkers = workersRes;
                renderWorkerTable(filterWorkers(elements.workerSearchInput ? elements.workerSearchInput.value : ''));
            }
            if (timelineRes) {
                cachedTimeline = timelineRes;
                renderTimeline(filterTimeline(activeTimelineFilter));
            }

            if (elements.footerHeartbeatText) {
                elements.footerHeartbeatText.textContent = `Cluster Synchronized at ${timestamp}`;
            }
        } catch (err) {
            console.error('Error fetching AEGIS dashboard data:', err);
            if (elements.clusterHealthText) {
                elements.clusterHealthText.textContent = 'DISCONNECTED';
                if (elements.clusterHealthBadge) elements.clusterHealthBadge.classList.add('down');
            }
        }
    }

    // Health Status UI Updates
    function updateHealthStatus(health) {
        if (!health) {
            if (elements.clusterHealthText) elements.clusterHealthText.textContent = 'CLUSTER OFFLINE';
            if (elements.clusterHealthBadge) elements.clusterHealthBadge.className = 'cluster-health-indicator down';
            if (elements.dbHealthBadge) { elements.dbHealthBadge.textContent = 'OFFLINE'; elements.dbHealthBadge.className = 'meta-badge badge-red'; }
            if (elements.redisHealthBadge) { elements.redisHealthBadge.textContent = 'OFFLINE'; elements.redisHealthBadge.className = 'meta-badge badge-red'; }
            return;
        }

        const isUp = health.status === 'UP';
        if (elements.clusterHealthText) elements.clusterHealthText.textContent = isUp ? 'CLUSTER OPERATIONAL' : 'DEGRADED';
        if (elements.clusterHealthBadge) elements.clusterHealthBadge.className = isUp ? 'cluster-health-indicator' : 'cluster-health-indicator down';

        if (elements.dbHealthBadge) {
            const dbOk = health.postgres === 'ok';
            elements.dbHealthBadge.textContent = dbOk ? 'CONNECTED' : 'DISCONNECTED';
            elements.dbHealthBadge.className = dbOk ? 'meta-badge badge-green' : 'meta-badge badge-red';
        }

        if (elements.redisHealthBadge) {
            const redisOk = health.redis === 'ok';
            elements.redisHealthBadge.textContent = redisOk ? 'CONNECTED' : 'DISCONNECTED';
            elements.redisHealthBadge.className = redisOk ? 'meta-badge badge-green' : 'meta-badge badge-red';
        }
    }

    // Overview Cards & Doughnut Chart Updates
    function updateOverviewStats(stats, timestamp) {
        // Workflows
        if (elements.valTotalWorkflows) elements.valTotalWorkflows.textContent = (stats.total_workflows || 0).toLocaleString();
        const wfCounts = stats.workflows || {};
        if (elements.pillWfRunning) elements.pillWfRunning.innerHTML = `<span class="dot"></span> ${wfCounts.RUNNING || 0} Running`;
        if (elements.pillWfCompleted) elements.pillWfCompleted.innerHTML = `<span class="dot"></span> ${wfCounts.COMPLETED || 0} Completed`;
        if (elements.pillWfFailed) elements.pillWfFailed.innerHTML = `<span class="dot"></span> ${wfCounts.FAILED || 0} Failed`;

        // Queue
        const depth = stats.queue_depth || 0;
        if (elements.valQueueDepth) elements.valQueueDepth.textContent = depth.toLocaleString();
        if (elements.oldestQueuedVal) {
            const age = stats.oldest_queued_age_seconds || 0;
            elements.oldestQueuedVal.textContent = `${age.toFixed(1)}s`;
        }

        // Active Workers
        if (elements.valActiveWorkers) elements.valActiveWorkers.textContent = (stats.active_workers || 0).toLocaleString();
        if (elements.valTotalWorkers) elements.valTotalWorkers.textContent = `/ ${(stats.total_workers || 0)} Total`;

        // Dead Letter
        if (elements.valDeadLetter) elements.valDeadLetter.textContent = (stats.dead_letter_total || 0).toLocaleString();

        // Tasks Total Sub
        if (elements.tasksTotalSub) {
            elements.tasksTotalSub.textContent = `${(stats.total_tasks || 0).toLocaleString()} total tasks in cluster`;
        }

        // Push to Queue History Chart
        queueHistory.labels.push(timestamp);
        queueHistory.data.push(depth);
        if (queueHistory.labels.length > MAX_QUEUE_HISTORY_POINTS) {
            queueHistory.labels.shift();
            queueHistory.data.shift();
        }
        if (queueChart) {
            queueChart.update();
        }

        // Update Doughnut Status Chart
        const taskCounts = stats.tasks || {};
        const succeeded = taskCounts.SUCCEEDED || 0;
        const running = taskCounts.RUNNING || 0;
        const queued = taskCounts.QUEUED || 0;
        const pending = taskCounts.PENDING || 0;
        const failed = taskCounts.FAILED || 0;
        const deadLetter = taskCounts.DEAD_LETTERED || 0;

        if (statusChart) {
            statusChart.data.datasets[0].data = [succeeded, running, queued, pending, failed, deadLetter];
            statusChart.update();
        }
    }

    // Queue Breakdown Panels
    function updateQueueDetails(queue) {
        // By Priority
        if (elements.priorityList) {
            const byPriority = queue.by_priority || {};
            const entries = Object.entries(byPriority).sort((a, b) => Number(b[0]) - Number(a[0]));

            if (entries.length === 0) {
                elements.priorityList.innerHTML = '<div class="empty-placeholder">No tasks currently queued</div>';
            } else {
                elements.priorityList.innerHTML = entries.map(([priority, count]) => `
                    <div class="breakdown-row">
                        <div class="breakdown-meta">
                            <span class="priority-badge">P${escapeHtml(priority)}</span>
                            <span class="sub-label">${getPriorityLabel(Number(priority))}</span>
                        </div>
                        <span class="breakdown-count">${count} tasks</span>
                    </div>
                `).join('');
            }
        }

        // By Type
        if (elements.typeList) {
            const byType = queue.by_type || {};
            const entries = Object.entries(byType);

            if (entries.length === 0) {
                elements.typeList.innerHTML = '<div class="empty-placeholder">No tasks currently queued</div>';
            } else {
                elements.typeList.innerHTML = entries.map(([type, count]) => `
                    <div class="breakdown-row">
                        <div class="breakdown-meta">
                            <span class="tag">${escapeHtml(type)}</span>
                        </div>
                        <span class="breakdown-count">${count} tasks</span>
                    </div>
                `).join('');
            }
        }
    }

    function getPriorityLabel(priority) {
        if (priority >= 100) return 'Critical Priority';
        if (priority >= 75) return 'High Priority';
        if (priority >= 50) return 'Normal Priority';
        return 'Low Priority';
    }

    // Worker Fleet Table Rendering
    function filterWorkers(searchQuery) {
        if (!searchQuery) return cachedWorkers;
        const query = searchQuery.trim().toLowerCase();
        return cachedWorkers.filter(w => 
            (w.name && w.name.toLowerCase().includes(query)) ||
            (w.status && w.status.toLowerCase().includes(query)) ||
            (w.id && w.id.toLowerCase().includes(query))
        );
    }

    function renderWorkerTable(workers) {
        if (!elements.workerTableBody) return;
        if (elements.workerCountBadge) {
            elements.workerCountBadge.textContent = `${workers.length} registered workers`;
        }

        if (workers.length === 0) {
            elements.workerTableBody.innerHTML = `
                <tr><td colspan="7" class="empty-cell">No matching workers found in cluster</td></tr>
            `;
            return;
        }

        elements.workerTableBody.innerHTML = workers.map(worker => {
            const statusLower = (worker.status || 'offline').toLowerCase();
            const maxConcurrency = worker.max_concurrency || 1;
            const currentTasks = worker.current_tasks || 0;
            const pct = Math.min(100, Math.round((currentTasks / maxConcurrency) * 100));
            const lastHb = worker.last_heartbeat_at ? formatRelativeTime(worker.last_heartbeat_at) : 'Never';
            const capabilities = (worker.capabilities || []).map(c => `<span class="tag">${escapeHtml(c)}</span>`).join('');

            return `
                <tr>
                    <td>
                        <span class="status-badge ${statusLower}">
                            <span class="dot"></span> ${escapeHtml(worker.status)}
                        </span>
                    </td>
                    <td><strong>${escapeHtml(worker.name || 'Unnamed')}</strong></td>
                    <td class="mono-cell">${escapeHtml((worker.id || '').substring(0, 8))}...</td>
                    <td><div class="tag-list">${capabilities || '<span class="sub-label">Standard</span>'}</div></td>
                    <td>${currentTasks} / ${maxConcurrency}</td>
                    <td>
                        <div class="load-bar-wrap">
                            <div class="load-bar-track">
                                <div class="load-bar-fill" style="width: ${pct}%"></div>
                            </div>
                            <span class="mono-cell">${pct}%</span>
                        </div>
                    </td>
                    <td class="mono-cell">${lastHb}</td>
                </tr>
            `;
        }).join('');
    }

    // Activity Timeline Rendering
    function filterTimeline(statusFilter) {
        if (!statusFilter || statusFilter === 'ALL') return cachedTimeline;
        return cachedTimeline.filter(t => (t.status || '').toUpperCase() === statusFilter);
    }

    function renderTimeline(timelineItems) {
        if (!elements.timelineList) return;

        if (timelineItems.length === 0) {
            elements.timelineList.innerHTML = '<div class="empty-placeholder">No matching task attempts recorded</div>';
            return;
        }

        elements.timelineList.innerHTML = timelineItems.map(item => {
            const status = (item.status || 'UNKNOWN').toUpperCase();
            const badgeClass = getStatusBadgeClass(status);
            const timeAgo = item.started_at ? formatRelativeTime(item.started_at) : 'Just now';
            const duration = item.duration_ms != null ? `${item.duration_ms} ms` : 'Active';

            return `
                <div class="timeline-item status-${status}">
                    <div class="timeline-left">
                        <span class="attempt-badge ${badgeClass}">${status}</span>
                        <div>
                            <div class="timeline-task-name">${escapeHtml(item.task_name || 'Task ' + (item.task_id || '').substring(0, 8))}</div>
                            <div class="timeline-meta">
                                <span>Attempt #${item.attempt_number || 1}</span>
                                <span>•</span>
                                <span>Worker: ${escapeHtml(item.worker_name || 'Unassigned')}</span>
                            </div>
                            ${item.error_message ? `<div class="error-banner">${escapeHtml(item.error_message)}</div>` : ''}
                        </div>
                    </div>
                    <div class="timeline-right">
                        <span class="duration-pill">${duration}</span>
                        <span class="time-ago">${timeAgo}</span>
                    </div>
                </div>
            `;
        }).join('');
    }

    function getStatusBadgeClass(status) {
        switch (status) {
            case 'SUCCEEDED': return 'badge-succeeded';
            case 'FAILED': return 'badge-failed';
            case 'RUNNING': return 'badge-running';
            case 'TIMED_OUT': return 'badge-timedout';
            default: return 'badge-running';
        }
    }

    // Auto-Refresh Countdown & Loop
    function startAutoRefreshLoop() {
        resetCountdown();
        refreshTimer = setInterval(() => {
            fetchDashboardData();
            resetCountdown();
        }, REFRESH_INTERVAL_MS);
    }

    function resetCountdown() {
        nextRefreshTime = Date.now() + REFRESH_INTERVAL_MS;
        if (countdownInterval) clearInterval(countdownInterval);

        countdownInterval = setInterval(() => {
            const remaining = Math.max(0, nextRefreshTime - Date.now());
            const pct = (remaining / REFRESH_INTERVAL_MS) * 100;
            if (elements.refreshProgressBar) {
                elements.refreshProgressBar.style.width = `${pct}%`;
            }
        }, 100);
    }

    // Utilities
    function formatRelativeTime(isoString) {
        try {
            const date = new Date(isoString);
            const now = new Date();
            const diffSeconds = Math.round((now - date) / 1000);

            if (diffSeconds < 5) return 'Just now';
            if (diffSeconds < 60) return `${diffSeconds}s ago`;
            if (diffSeconds < 3600) return `${Math.floor(diffSeconds / 60)}m ago`;
            return `${Math.floor(diffSeconds / 3600)}h ago`;
        } catch {
            return isoString;
        }
    }

    function escapeHtml(str) {
        if (!str) return '';
        return String(str)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    // Start on DOM ready
    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }
})();
