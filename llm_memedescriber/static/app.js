const API_URL = '';
let currentMemeId = null;
let currentMemeFilename = null;
let currentMemeIsVideo = false;
let allMemes = [];
let filteredMemes = [];
let displayedMemes = [];
const itemsPerPage = 100;
let currentOffset = 0;
let isLoading = false;
let hasMoreMemes = true;
let totalMemeCount = 0;
let searchQuery = '';
let apiOffset = 0;
let totalFetched = 0;
let csrfToken = null;
let lastRateLimitWarningTime = 0;
let maxGenerationAttempts = null;
let syncStatusPolling = null;  // Interval ID for sync status polling
let syncStartTime = null;      // Timestamp when sync started

// ======================== CSRF Token Management ========================

async function initializeCSRFToken() {
    // Initialize CSRF token on page load for authenticated requests.
    try {
        const response = await fetch('/api/csrf-token');
        if (response.ok) {
            const data = await response.json();
            csrfToken = data.csrf_token;
            console.log('CSRF token initialized successfully');
        } else {
            console.warn('Failed to initialize CSRF token (may not be authenticated)');
        }
    } catch (error) {
        console.warn('CSRF token initialization skipped:', error);
    }
}

function getSecurityHeaders() {
    // Return security headers including CSRF token if available.
    const headers = {
        'Content-Type': 'application/json'
    };
    if (csrfToken) {
        headers['X-CSRF-Token'] = csrfToken;
    }
    return headers;
}

function isGenerationExhausted(meme) {
    // The worker stops retrying once attempts reach the limit; the retry button is the way out.
    return maxGenerationAttempts !== null && meme.processed !== true && meme.status !== 'unsupported'
        && (meme.attempts || 0) >= maxGenerationAttempts;
}

// ======================== HTML Utility ========================

function escapeHtml(text) {
    if (!text) return '';
    const div = document.createElement('div');
    div.textContent = text;
    // Also escape quotes: the result is interpolated into double-quoted HTML attributes (alt, title)
    return div.innerHTML.replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

async function loadMemes() {
    try {
        console.log('=== Starting loadMemes ===');
        
        // Initialize CSRF token first
        await initializeCSRFToken();
        
        console.log('Testing API health...');
        const healthResponse = await fetch(`/health`, { timeout: 2000 });
        console.log('Health check response:', healthResponse.status);
        
        if (!healthResponse.ok) {
            throw new Error(`API not responding: ${healthResponse.status}`);
        }
        
        console.log('API is responsive, initializing memes list...');
        
        try {
            const statsResponse = await fetch('/api/stats');
            if (statsResponse.ok) {
                const statsData = await statsResponse.json();
                maxGenerationAttempts = statsData.max_generation_attempts || 3;
                console.log('Loaded max_generation_attempts from backend:', maxGenerationAttempts);
            } else {
                maxGenerationAttempts = 3;  // Fallback
            }
        } catch (e) {
            console.debug('Failed to load max_generation_attempts from backend, using default:', e);
            maxGenerationAttempts = 3;  // Fallback
        }
        
        allMemes = [];
        filteredMemes = [];
        displayedMemes = [];
        apiOffset = 0;
        totalFetched = 0;
        currentOffset = 0;
        hasMoreMemes = true;
        searchQuery = '';
        
        await fetchMoreFromAPI();
        
        const total = allMemes.length;
        const processed = allMemes.filter(m => m.processed === true).length;
        const pending = total - processed;
        updateStats({total_memes: total, processed_memes: processed, unprocessed_memes: pending});
        
        console.log('Calling renderInitial...');
        renderInitial();
        setupInfiniteScroll();
        console.log('=== Memes loaded successfully ===');
    } catch (error) {
        console.error('Error loading memes:', error);
        showAlert(`Failed to load memes: ${error.message}`, 'error');
    }
}

function resetMemeState() {
    allMemes = [];
    filteredMemes = [];
    displayedMemes = [];
    apiOffset = 0;
    totalFetched = 0;
    currentOffset = 0;
    hasMoreMemes = true;
    searchQuery = '';
}

function showLogoutButton() {
    fetch('/api/csrf-token')
        .then(response => {
            const logoutBtn = document.getElementById('logoutBtn');
            const tokensBtn = document.getElementById('tokensBtn');
            const logoutBtnMobile = document.getElementById('logoutBtnMobile');
            const tokensBtnMobile = document.getElementById('tokensBtnMobile');
            const logoutBtnDefault = document.getElementById('logoutBtnMobileDefault');
            const tokensBtnDefault = document.getElementById('tokensBtnMobileDefault');
            const isAuthenticated = response.status !== 401;
            
            if (logoutBtn) {
                logoutBtn.style.display = isAuthenticated ? 'inline-block' : 'none';
            }
            if (tokensBtn) {
                tokensBtn.style.display = isAuthenticated ? 'inline-block' : 'none';
            }
            if (logoutBtnMobile) {
                logoutBtnMobile.style.display = isAuthenticated ? 'block' : 'none';
            }
            if (tokensBtnMobile) {
                tokensBtnMobile.style.display = isAuthenticated ? 'block' : 'none';
            }
            if (logoutBtnDefault) {
                logoutBtnDefault.style.display = isAuthenticated ? 'block' : 'none';
            }
            if (tokensBtnDefault) {
                tokensBtnDefault.style.display = isAuthenticated ? 'block' : 'none';
            }
        })
        .catch(() => {
            const logoutBtn = document.getElementById('logoutBtn');
            const tokensBtn = document.getElementById('tokensBtn');
            const logoutBtnMobile = document.getElementById('logoutBtnMobile');
            const tokensBtnMobile = document.getElementById('tokensBtnMobile');
            const logoutBtnDefault = document.getElementById('logoutBtnMobileDefault');
            const tokensBtnDefault = document.getElementById('tokensBtnMobileDefault');
            if (logoutBtn) logoutBtn.style.display = 'none';
            if (tokensBtn) tokensBtn.style.display = 'none';
            if (logoutBtnMobile) logoutBtnMobile.style.display = 'none';
            if (tokensBtnMobile) tokensBtnMobile.style.display = 'none';
            if (logoutBtnDefault) logoutBtnDefault.style.display = 'none';
            if (tokensBtnDefault) tokensBtnDefault.style.display = 'none';
        });
}

function initializeAuthState() {
    // Initialize authentication state and toggle button visibility
    showLogoutButton();
}

function setSyncButtonState(enabled) {
    const refreshBtn = document.querySelector('button[onclick="startSyncJob()"]');
    refreshBtn.disabled = !enabled;
    refreshBtn.textContent = enabled ? 'Refresh' : '⏳ Syncing...';
}

async function pollSyncStatus() {
    /**Poll the /sync/status endpoint to get current operation status and update UI.*/
    try {
        const response = await fetch('/sync/status', {
            method: 'GET',
            headers: { 'Content-Type': 'application/json' }
        });

        if (!response.ok) {
            console.warn('Failed to get sync status:', response.status);
            return;
        }

        const status = await response.json();
        updateSyncButtonStatus(status);

        // Stop polling if completed or no operation
        if (!status.operation || status.operation === 'completed') {
            if (syncStatusPolling) {
                clearInterval(syncStatusPolling);
                syncStatusPolling = null;
            }
        }
    } catch (error) {
        console.error('Error polling sync status:', error);
    }
}

function updateSyncButtonStatus(status) {
    /**Update sync button text based on current operation status.*/
    const refreshBtn = document.querySelector('button[onclick="startSyncJob()"]');
    if (!refreshBtn) return;

    const operation = status.operation;

    if (operation === 'syncing') {
        refreshBtn.textContent = '⏳ Syncing...';
    } else if (operation === 'completed') {
        refreshBtn.textContent = '✓ Complete';
        // Will be reset to "Refresh" in finally block
    }
}

async function startSyncJob() {
    try {
        console.log('Starting sync job...');
        const refreshBtn = document.querySelector('button[onclick="startSyncJob()"]');
        refreshBtn.disabled = true;
        refreshBtn.textContent = '⏳ Starting...';

        syncStartTime = Date.now();

        const response = await fetch('/sync', {
            method: 'POST',
            headers: {
                'Content-Type': 'application/json'
            }
        });

        if (response.status === 429) {
            showRateLimitWarning();
            showError('Rate limit reached. Processing will retry automatically on the next sync cycle.');
            return;
        }

        if (!response.ok) {
            throw new Error(`Sync failed: ${response.status} ${response.statusText}`);
        }

        // Start polling for status updates (every 2 seconds)
        syncStatusPolling = setInterval(pollSyncStatus, 2000);

        const data = await response.json();
        console.log('Sync completed:', data);

        // Stop polling
        if (syncStatusPolling) {
            clearInterval(syncStatusPolling);
            syncStatusPolling = null;
        }

        // Build success message from new response format
        let successMessage = data.message || 'Sync completed successfully';

        // Extract nested result if using new format
        const result = data.result || data;

        // Check if we got rate limited during sync
        if (result.rate_limited) {
            showRateLimitWarning();
            successMessage += `. Rate limit reached - will retry automatically on next cycle.`;
        }

        showAlert(successMessage, 'success');

        // Reload memes after sync
        await loadMemes();
    } catch (error) {
        console.error('Error during sync:', error);
        showAlert(`Sync failed: ${error.message}`, 'error');

        // Stop polling on error
        if (syncStatusPolling) {
            clearInterval(syncStatusPolling);
            syncStatusPolling = null;
        }
    } finally {
        const refreshBtn = document.querySelector('button[onclick="startSyncJob()"]');
        refreshBtn.disabled = false;
        refreshBtn.textContent = 'Refresh';
    }
}

// ======================== Upload ========================

let isUploading = false;

function setUploadButtonsState(uploading) {
    document.querySelectorAll('.upload-btn').forEach(btn => {
        btn.disabled = uploading;
        btn.textContent = uploading ? '⏳ Uploading...' : (btn.dataset.label || btn.textContent);
    });
}

function showUploadSummary(results) {
    const count = status => results.filter(r => r.status === status).length;
    // 'rejected' files can never be added; 'failed' ones hit a storage problem and can be sent again
    const rejected = results.filter(r => r.status === 'rejected' || r.status === 'failed');
    const summary = `Added ${count('created')}, already in the library ${count('exists')}, ` +
        `queued ${count('queued')}, rejected ${count('rejected')}, failed ${count('failed')}`;
    const lines = rejected.map(r => `<div class="small">${escapeHtml(r.filename)}: ${escapeHtml(r.error || r.status)}</div>`);

    const alertEl = document.createElement('div');
    alertEl.className = `alert ${rejected.length ? 'alert-warning' : 'alert-success'} alert-dismissible fade show position-fixed top-0 start-50 translate-middle-x mt-3`;
    alertEl.style.zIndex = '9999';
    alertEl.style.maxWidth = '90vw';
    alertEl.innerHTML = `
        <div>${escapeHtml(summary)}</div>${lines.join('')}
        <button type="button" class="btn-close" data-bs-dismiss="alert"></button>
    `;
    document.body.appendChild(alertEl);
    setTimeout(() => alertEl.remove(), rejected.length ? 15000 : 5000);
}

async function uploadFiles(fileList) {
    const files = Array.from(fileList || []);
    if (files.length === 0 || isUploading) return;

    isUploading = true;
    setUploadButtonsState(true);
    showAlert(`Uploading ${files.length} file(s)...`, 'success');

    try {
        const formData = new FormData();
        files.forEach(file => formData.append('files', file));

        // No Content-Type header: the browser sets the multipart boundary itself
        const response = await fetch('/memes', { method: 'POST', body: formData });

        if (response.status === 429) {
            showRateLimitWarning();
            showError('Rate limit reached. Try uploading again in a moment.');
            return;
        }
        if (!response.ok) {
            let detail = response.statusText;
            try {
                const body = await response.json();
                if (body.detail) detail = typeof body.detail === 'string' ? body.detail : JSON.stringify(body.detail);
            } catch (e) {
                // Non-JSON error body: keep the status text
            }
            const hint = response.status === 413 ? ' (too large, try fewer or smaller files)' : '';
            showError(`Upload failed: ${response.status} ${detail}${hint}`);
            return;
        }

        const data = await response.json();
        showUploadSummary(data.results || []);
        await loadMemes();
    } catch (error) {
        console.error('Error during upload:', error);
        showError(`Upload failed: ${error.message}`);
    } finally {
        isUploading = false;
        setUploadButtonsState(false);
    }
}

function handleUploadInput(input) {
    uploadFiles(input.files);
    input.value = '';  // Allow choosing the same file again
}

function setupDropZone() {
    const zone = document.getElementById('memesContainer');
    if (!zone) return;

    const hasFiles = e => e.dataTransfer && Array.from(e.dataTransfer.types || []).includes('Files');
    let depth = 0;  // dragenter/dragleave also fire for child elements

    zone.addEventListener('dragenter', e => {
        if (!hasFiles(e)) return;
        e.preventDefault();
        depth++;
        zone.classList.add('drag-over');
    });
    zone.addEventListener('dragover', e => {
        if (hasFiles(e)) e.preventDefault();  // required to allow the drop
    });
    zone.addEventListener('dragleave', e => {
        if (!hasFiles(e)) return;
        depth = Math.max(0, depth - 1);
        if (depth === 0) zone.classList.remove('drag-over');
    });
    zone.addEventListener('drop', e => {
        if (!hasFiles(e)) return;
        e.preventDefault();  // otherwise the browser navigates to the dropped file
        depth = 0;
        zone.classList.remove('drag-over');
        uploadFiles(e.dataTransfer.files);
    });
}

document.addEventListener('DOMContentLoaded', () => {
    document.querySelectorAll('.upload-btn').forEach(btn => { btn.dataset.label = btn.textContent; });
    setupDropZone();
});

async function fetchMoreFromAPI() {
    if (isLoading) return;
    
    isLoading = true;
    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), 5000);
    
    try {
        console.log(`Fetching from API: offset=${apiOffset}, limit=2000`);
        
        const response = await fetch(`/memes?limit=2000&offset=${apiOffset}`, {
            signal: controller.signal
        });
        
        clearTimeout(timeoutId);
        
        if (response.status === 429) {
            showRateLimitWarning();
            hasMoreMemes = false;
            throw new Error('Rate limit exceeded');
        }
        
        if (!response.ok) {
            throw new Error(`API error: ${response.status} ${response.statusText}`);
        }
        
        const data = await response.json();
        const newMemes = Array.isArray(data) ? data : (data.memes || []);
        
        console.log(`API returned ${newMemes.length} memes from offset ${apiOffset}`);
        
        if (newMemes.length > 0) {
            allMemes = allMemes.concat(newMemes);
            filteredMemes = allMemes;
            totalFetched = allMemes.length;
            apiOffset += newMemes.length;
            
            hasMoreMemes = newMemes.length === 2000;
        } else {
            hasMoreMemes = false;
        }
        
        console.log(`Total memes in memory: ${allMemes.length}, hasMore: ${hasMoreMemes}`);
    } catch (error) {
        console.error('Error fetching from API:', error);
        hasMoreMemes = false;
    } finally {
        isLoading = false;
    }
}

function renderInitial() {
    const container = document.getElementById('memesContainer');
    if (!container) {
        console.debug('renderInitial: #memesContainer not found, skipping render');
        return;
    }
    
    displayedMemes = [];
    currentOffset = 0;
    container.innerHTML = '';
    loadMoreMemes();
}

function loadMoreMemes() {
    if (isLoading) {
        console.log('loadMoreMemes skipped - already loading');
        return;
    }
    
    console.log(`loadMoreMemes: currentOffset=${currentOffset}, displayedMemes=${displayedMemes.length}, allMemes=${allMemes.length}, itemsPerPage=${itemsPerPage}`);
    
    if (currentOffset + itemsPerPage > allMemes.length && hasMoreMemes) {
        console.log('Need more data from API - fetching...');
        const loadingIndicator = document.getElementById('loadingIndicator');
        if (loadingIndicator) {
            loadingIndicator.style.display = 'block';
        }
        fetchMoreFromAPI().then(() => {
            loadMoreMemesFromCached();
        });
    } else {
        loadMoreMemesFromCached();
    }
}

function loadMoreMemesFromCached() {
    try {
        const nextBatch = filteredMemes.slice(currentOffset, currentOffset + itemsPerPage);
        
        if (nextBatch.length === 0) {
            showEndOfList(true);
            showLoadingIndicator(false);
            console.log('No more memes to display');
            return;
        }
        
        displayedMemes = displayedMemes.concat(nextBatch);
        currentOffset += itemsPerPage;
        
        if (currentOffset >= filteredMemes.length && !hasMoreMemes) {
            showEndOfList(true);
        }
        
        renderDisplayedMemes();
        
    } catch (error) {
        console.error('Error loading more memes:', error);
        showError('Error loading more memes');
    } finally {
        showLoadingIndicator(false);
    }
}

function renderDisplayedMemes() {
    const container = document.getElementById('memesContainer');
    if (!container) {
        console.debug('renderDisplayedMemes: #memesContainer not found, skipping render');
        return;
    }
    
    if (displayedMemes.length === 0) {
        container.innerHTML = `
            <div class="col-12 text-center py-5">
                <p class="text-muted">No memes found</p>
            </div>
        `;
        return;
    }

    try {
        container.innerHTML = displayedMemes.map(meme => `
            <div class="col-md-6 col-lg-4">
                <div class="card meme-card h-100 position-relative">
                    ${(meme.duplicate_group_id && meme.is_false_positive !== true) ? 
                        `<div class="position-absolute top-0 end-0 m-2">
                            <button class="btn btn-sm btn-warning" onclick="openDeduplicationPanel('${meme.id}')" 
                                    style="padding: 2px 6px; font-size: 12px;">⚠️ Similar</button>
                        </div>` : ''}
                    <img src="/memes/${meme.id}/preview" 
                         class="card-img-top cursor-pointer" 
                         style="height: 300px; object-fit: contain; background: #f8f9fa; cursor: pointer;"
                         alt="${escapeHtml(meme.filename)}"
                         data-bs-toggle="modal" data-bs-target="#memeModal" data-meme-id="${meme.id}"
                         onerror="this.src='/static/placeholder.png'">
                    <div class="card-body d-flex flex-column cursor-pointer" data-bs-toggle="modal" data-bs-target="#memeModal" data-meme-id="${meme.id}">
                        <h6 class="card-title text-truncate">${escapeHtml(meme.filename)}</h6>
                        <p class="card-text mb-2 small flex-grow-1">
                            ${escapeHtml((meme.description || '').substring(0, 100))}...
                        </p>
                        <small class="text-secondary">
                            ${meme.processed === true ? '<span class="badge bg-success">Processed</span>'
                                : isGenerationExhausted(meme) ? '<span class="badge bg-danger" title="Gave up after repeated failures - open it and retry">Failed</span>'
                                : '<span class="badge bg-warning">Pending</span>'}
                        </small>
                    </div>
                </div>
            </div>
        `).join('');
    } catch (error) {
        console.error('Error rendering memes:', error);
        container.innerHTML = `<div class="col-12"><div class="alert alert-danger">Error rendering memes: ${error.message}</div></div>`;
    }
}

function setupInfiniteScroll() {
    const observer = new IntersectionObserver((entries) => {
        entries.forEach(entry => {
            if (entry.isIntersecting && !isLoading) {
                console.log('Sentinel element visible - loading more memes');
                const loadingIndicator = document.getElementById('loadingIndicator');
                if (loadingIndicator) {
                    loadingIndicator.style.display = 'block';
                }
                loadMoreMemes();
            }
        });
    }, { threshold: 0.1 });
    
    let sentinel = document.getElementById('scrollSentinel');
    if (!sentinel) {
        sentinel = document.createElement('div');
        sentinel.id = 'scrollSentinel';
        sentinel.style.height = '100px';
        document.getElementById('memesContainer').parentElement.appendChild(sentinel);
    }
    observer.observe(sentinel);
}

function updateStats(stats) {
    const total = stats.total_memes || 0;
    const processed = stats.processed_memes || 0;
    const pending = stats.unprocessed_memes || 0;
    
    const statsText = `Total: ${total} | Processed: ${processed} | Pending: ${pending}`;
    const statsEl = document.getElementById('statsText');
    if (statsEl) {
        statsEl.textContent = statsText;
    } else {
        console.debug('updateStats: #statsText not found in DOM, skipping');
    }
    console.log('Stats updated:', statsText);
}

function handleSearch() {
    const desktopInput = document.getElementById('searchInput');
    
    let query = desktopInput?.value?.toLowerCase().trim() || '';
    
    const clearBtn = document.getElementById('clearSearchBtn');
    
    if (query.length > 0) {
        if (clearBtn) clearBtn.style.display = 'block';
    } else {
        if (clearBtn) clearBtn.style.display = 'none';
    }
    
    searchQuery = query;
    
    if (!query) {
        filteredMemes = allMemes;
    } else {
        filteredMemes = allMemes.filter(meme => 
            meme.filename.toLowerCase().includes(query) ||
            (meme.description && meme.description.toLowerCase().includes(query)) ||
            (meme.category && meme.category.toLowerCase().includes(query)) ||
            (meme.keywords && meme.keywords.toLowerCase().includes(query)) ||
            (meme.text_in_image && meme.text_in_image.toLowerCase().includes(query))
        );
    }
    
    displayedMemes = [];
    currentOffset = 0;
    hasMoreMemes = filteredMemes.length > 0;
    
    const endMessage = document.getElementById('endOfListMessage');
    if (endMessage) {
        endMessage.style.display = 'none';
    }
    
    loadMoreMemes();
}

function clearSearch() {
    document.getElementById('searchInput').value = '';
    const clearBtn = document.getElementById('clearSearchBtn');
    if (clearBtn) clearBtn.style.display = 'none';
    filteredMemes = allMemes;
    searchQuery = '';
    
    displayedMemes = [];
    currentOffset = 0;
    hasMoreMemes = filteredMemes.length > 0;
    
    const endMessage = document.getElementById('endOfListMessage');
    if (endMessage) {
        endMessage.style.display = 'none';
    }
    
    loadMoreMemes();
}

async function viewMeme(memeId) {
    currentMemeId = memeId;
    
    // Show loading state
    const memePreview = document.getElementById('memePreview');
    const generationSpinner = document.getElementById('generationLoadingSpinner');
    
    if (memePreview) memePreview.style.display = 'none';
    if (generationSpinner) generationSpinner.style.display = 'block';
    
    try {
        // Add timeout to fetch (10 seconds)
        const controller = new AbortController();
        const timeout = setTimeout(() => controller.abort(), 10000);
        
        const response = await fetch(`/memes/${memeId}`, { signal: controller.signal });
        clearTimeout(timeout);
        
        if (!response.ok) throw new Error('Meme not found');
        
        const meme = await response.json();
        
        // Race condition check: if user closed modal or opened another meme, abort
        if (currentMemeId !== memeId) {
            console.log('viewMeme: aborted due to meme change');
            return;
        }
        
        const titleEl = document.getElementById('memeTitle');
        titleEl.textContent = meme.filename;
        titleEl.setAttribute('title', meme.filename);

        const isVideo = (meme.content_type || '').startsWith('video/');
        currentMemeFilename = meme.filename;
        currentMemeIsVideo = isVideo;
        const imageElement = document.getElementById('memeImage');
        const videoElement = document.getElementById('memeVideo');
        const videoSource = document.getElementById('memeVideoSource');

        if (isVideo) {
            imageElement.style.display = 'none';
            videoElement.style.display = 'block';

            videoSource.src = `/memes/${memeId}/download`;
            videoSource.type = meme.content_type;
            videoElement.load();
            // Auto-play the video
            try {
                await videoElement.play();
            } catch (err) {
                console.log('Autoplay prevented by browser:', err);
            }
        } else {
            videoElement.style.display = 'none';
            imageElement.style.display = 'block';
            imageElement.src = `/memes/${memeId}/preview?size=600`;
        }
        
        // Show memePreview, hide loading spinner
        if (memePreview) memePreview.style.display = 'block';
        if (generationSpinner) generationSpinner.style.display = 'none';
        
        document.getElementById('memeCategory').value = meme.category || '';
        
        const keywordsList = (meme.keywords || '').split(',').map(k => k.trim()).filter(k => k);
        window.currentKeywords = keywordsList;
        renderKeywordBadges();
        
        const keywordInput = document.getElementById('memeKeywordsInput');
        keywordInput.value = '';
        
        // Remove old handler and add new one to prevent accumulation
        const newKeydownHandler = function(e) {
            if (e.key === 'Enter') {
                e.preventDefault();
                const newKeyword = this.value.trim();
                if (newKeyword && !window.currentKeywords.includes(newKeyword)) {
                    window.currentKeywords.push(newKeyword);
                    renderKeywordBadges();
                    this.value = '';
                }
            }
        };
        
        // Clone and replace to remove old listeners
        const newKeywordInput = keywordInput.cloneNode(true);
        keywordInput.parentNode.replaceChild(newKeywordInput, keywordInput);
        newKeywordInput.addEventListener('keydown', newKeydownHandler);
        
        document.getElementById('memeTextInImage').value = meme.text_in_image || '';
        document.getElementById('memeDescription').value = meme.description || '';
        
        const details = [
            `ID: ${meme.id}`,
            `Status: ${meme.processed === true ? 'Processed' : (isGenerationExhausted(meme) ? 'Failed (retry available)' : 'Pending')}`,
            meme.size ? `Size: ${(meme.size / 1024 / 1024).toFixed(2)} MB` : '',
            meme.attempts ? `Attempts: ${meme.attempts}` : ''
        ].filter(x => x).join(' | ');
        
        document.getElementById('memeDetails').textContent = details;
        
        const dedupeBtn = document.getElementById('dedupeBtn');
        const recalcBtn = document.getElementById('recalcPhashBtn');
        const retryBtn = document.getElementById('retryDescriptionBtn');
        
        if (!meme.phash) {
            recalcBtn.style.display = 'inline-block';
            dedupeBtn.style.display = 'none';
        } else if (meme.duplicate_group_id && !meme.is_false_positive) {
            dedupeBtn.style.display = 'inline-block';
            recalcBtn.style.display = 'none';
        } else {
            dedupeBtn.style.display = 'none';
            recalcBtn.style.display = 'none';
        }
        
        // Show retry button if attempts >= max_generation_attempts and status is not filled
        if ((meme.attempts || 0) >= maxGenerationAttempts && meme.status !== 'filled' && meme.status !== 'unsupported') {
            retryBtn.style.display = 'inline-block';
        } else {
            retryBtn.style.display = 'none';
        }
    } catch (error) {
        console.error('Error loading meme:', error);
        // Hide spinner and show preview (which now shows error state)
        if (generationSpinner) generationSpinner.style.display = 'none';
        if (memePreview) memePreview.style.display = 'block';
        showError('Failed to load meme: ' + (error.name === 'AbortError' ? 'Request timeout' : error.message));
    }
}

function searchByKeyword(keyword) {
    const modal = bootstrap.Modal.getInstance(document.getElementById('memeModal'));
    if (modal) {
        modal.hide();
    }
    
    document.getElementById('searchInput').value = keyword;
    handleSearch();
}

function renderKeywordBadges() {
    const container = document.getElementById('keywordsBadges');
    container.innerHTML = '';
    window.currentKeywords.forEach((keyword, idx) => {
        const badge = document.createElement('span');
        badge.className = 'badge bg-primary d-flex align-items-center gap-2';
        badge.style.padding = '6px 10px';
        badge.style.cursor = 'pointer';
        badge.title = 'Click to search';
        
        const textSpan = document.createElement('span');
        textSpan.textContent = keyword;
        textSpan.style.cursor = 'pointer';
        textSpan.onclick = (e) => {
            e.stopPropagation();
            searchByKeyword(keyword);
        };
        
        const closeBtn = document.createElement('button');
        closeBtn.type = 'button';
        closeBtn.className = 'btn-close btn-close-white';
        closeBtn.style.fontSize = '0.7rem';
        closeBtn.title = 'Remove';
        closeBtn.onclick = (e) => {
            e.stopPropagation();
            removeKeyword(idx);
        };
        
        badge.appendChild(textSpan);
        badge.appendChild(closeBtn);
        container.appendChild(badge);
    });
}

function removeKeyword(idx) {
    window.currentKeywords.splice(idx, 1);
    renderKeywordBadges();
}

    function openMemeDetail(memeId) {
        try {
            // Open modal and load meme data
            const modalElement = document.getElementById('memeModal');
            const modal = bootstrap.Modal.getOrCreateInstance(modalElement);
            modal.show();
            viewMeme(memeId);
        } catch (e) {
            console.error('Unable to open meme detail for', memeId, e);
            showError('Failed to open meme details');
        }
    }

    async function openMemeSimplePreview(memeId) {
        try {
            // Callers (share link list) only know the id, so fetch the name and content type.
            const metaResponse = await fetch(`/memes/${memeId}`);
            if (!metaResponse.ok) throw new Error('Meme not found');
            const meme = await metaResponse.json();

            const modalElement = document.getElementById('memeSimplePreviewModal');
            const modal = bootstrap.Modal.getOrCreateInstance(modalElement);
            
            document.getElementById('simpleMemeTitle').textContent = meme.filename;
            
            const imgEl = document.getElementById('simpleMemeImage');
            const vidEl = document.getElementById('simpleMemeVideo');
            const vidSource = document.getElementById('simpleMemeVideoSource');
            const loadingEl = document.getElementById('simpleMemeLoading');
            
            // Reset state
            imgEl.style.display = 'none';
            vidEl.style.display = 'none';
            loadingEl.style.display = 'flex';
            
            modal.show();
            
            const isVideo = (meme.content_type || '').startsWith('video/');
            
            if (isVideo) {
                vidSource.src = `/memes/${memeId}/download`;
                vidSource.type = meme.content_type;
                
                vidEl.oncanplay = () => {
                    loadingEl.style.display = 'none';
                    vidEl.style.display = 'block';
                    vidEl.play().catch(e => console.log('Autoplay blocked', e));
                };
                vidEl.load();
            } else {
                imgEl.onload = () => {
                    loadingEl.style.display = 'none';
                    imgEl.style.display = 'block';
                };
                imgEl.onerror = () => {
                    loadingEl.style.display = 'none';
                    showError('Failed to load image preview');
                };
                // Use large preview
                imgEl.src = `/memes/${memeId}/preview?size=800`;
            }
            
        } catch (e) {
            console.error('Unable to open simple preview for', memeId, e);
            showError('Failed to open preview');
        }
    }

async function retryDescriptionGeneration() {
    if (!currentMemeId) return;
    
    if (!confirm('Force retry description generation for this meme?')) return;
    
    try {
        // Show loading spinner, hide preview
        const previewDiv = document.getElementById('memePreview');
        const spinnerDiv = document.getElementById('generationLoadingSpinner');
        const imageEl = document.getElementById('memeImage');
        const videoEl = document.getElementById('memeVideo');
        
        previewDiv.style.display = 'none';
        spinnerDiv.style.display = 'block';
        imageEl.style.display = 'none';
        videoEl.style.display = 'none';
        
        const response = await fetch(`/memes/${currentMemeId}/force-description`, {
            method: 'POST',
            headers: {'Content-Type': 'application/json'}
        });
        
        // Hide spinner
        spinnerDiv.style.display = 'none';
        
        if (response.status === 429) {
            previewDiv.style.display = 'block';
            showError('Rate limit reached. Processing will retry automatically on the next sync cycle.');
            return;
        }
        
        if (!response.ok) {
            previewDiv.style.display = 'block';
            const errorData = await response.json();
            showError(`Error (${response.status}): ${errorData.detail || 'Failed to generate description'}`);
            return;
        }
        
        const updatedMeme = await response.json();
        
        // If description was generated successfully, reload page
        if (updatedMeme.description && updatedMeme.status === 'filled') {
            showSuccess('Description generated successfully! Reloading...');
            await new Promise(resolve => setTimeout(resolve, 1000));
            location.reload();
        } else {
            previewDiv.style.display = 'block';
            showError('Description generation did not produce results. Please check the sync logs.');
        }
    } catch (error) {
        console.error('Error retrying description generation:', error);
        // Show preview again on error
        document.getElementById('generationLoadingSpinner').style.display = 'none';
        document.getElementById('memePreview').style.display = 'block';
        showError(`Error: ${error.message}`);
    }
}

async function saveMeme() {
    if (!currentMemeId) return;
    
    const category = document.getElementById('memeCategory').value;
    const keywords = (window.currentKeywords || []).join(', ');
    const description = document.getElementById('memeDescription').value;
    
    try {
        const response = await fetch(`/memes/${currentMemeId}`, {
            method: 'PATCH',
            headers: getSecurityHeaders(),
            body: JSON.stringify({category, keywords, description})
        });
        
        if (!response.ok) throw new Error('Failed to save');
        
        showAlert('Meme updated!', 'success');
        bootstrap.Modal.getInstance(document.getElementById('memeModal')).hide();
        loadMemes();
    } catch (error) {
        console.error('Error saving meme:', error);
        showAlert('Failed to save meme', 'error');
    }
}

function downloadMeme() {
    if (!currentMemeId) return;
    
    const downloadUrl = `/memes/${currentMemeId}/download`;
    const link = document.createElement('a');
    link.href = downloadUrl;
    link.download = currentMemeFilename || currentMemeId;
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
}

async function copyMemeToClipboard() {
    if (!currentMemeId) return;

    const isVideo = currentMemeIsVideo;

    // Helper to get signed share link (now only used for videos)
    async function getShareLink() {
        try {
            const resp = await fetch(`/memes/${currentMemeId}/share-link`);
            if (!resp.ok) throw new Error('Failed to generate share link');
            const data = await resp.json();
            return data.url;
        } catch (e) {
            console.error('Error fetching share link:', e);
            return window.location.origin + `/memes/${currentMemeId}/download`;
        }
    }

    // If it's a video, we fetch a signed temporary link
    if (isVideo) {
        try {
            const shareUrl = await getShareLink();
            await navigator.clipboard.writeText(shareUrl);
            showAlert('Temporary share link copied! (Valid for 24h)', 'success');
        } catch (err) {
            console.error('Failed to copy video URL:', err);
            showError('Failed to copy video URL');
        }
        return;
    }

    // Try to copy image data
    try {
        const downloadUrl = `/memes/${currentMemeId}/download`;
        const response = await fetch(downloadUrl);
        if (!response.ok) throw new Error('Failed to fetch image data');
        const originalBlob = await response.blob();

        let blobToCopy = originalBlob;

        // The Clipboard API is strict about MIME types. Most browsers reliably support 'image/png'.
        if (originalBlob.type !== 'image/png') {
            try {
                blobToCopy = await convertBlobToPng(originalBlob);
            } catch (conversionError) {
                console.warn('PNG conversion failed, trying original blob:', conversionError);
            }
        }

        try {
            const item = new ClipboardItem({ [blobToCopy.type]: blobToCopy });
            await navigator.clipboard.write([item]);
            showAlert('Image copied to clipboard!', 'success');
        } catch (writeError) {
            console.warn('Clipboard write failed:', writeError);
            showError('Browser rejected image data copy');
        }
    } catch (error) {
        console.error('Copy to clipboard error:', error);
        showError('Failed to copy image to clipboard');
    }
}

// Helper function to convert any image blob to a PNG blob
function convertBlobToPng(blob) {
    return new Promise((resolve, reject) => {
        const img = new Image();
        const url = URL.createObjectURL(blob);
        
        img.onload = () => {
            try {
                const canvas = document.createElement('canvas');
                canvas.width = img.width;
                canvas.height = img.height;
                
                const ctx = canvas.getContext('2d');
                ctx.drawImage(img, 0, 0);
                
                canvas.toBlob((pngBlob) => {
                    if (pngBlob) {
                        resolve(pngBlob);
                    } else {
                        reject(new Error('Canvas toBlob returned null'));
                    }
                    URL.revokeObjectURL(url);
                }, 'image/png');
            } catch (e) {
                URL.revokeObjectURL(url);
                reject(e);
            }
        };
        
        img.onerror = (e) => {
            URL.revokeObjectURL(url);
            reject(new Error('Failed to load image for conversion'));
        };
        
        img.src = url;
    });
}

function showAlert(message, type = 'success', duration = 5000) {
    const alert = document.createElement('div');
    const className = type === 'error' ? 'alert-danger' : 'alert-success';
    const timeoutDuration = type === 'error' ? duration : 3000;
    
    alert.className = `alert ${className} alert-dismissible fade show position-fixed top-0 start-50 translate-middle-x mt-3`;
    alert.style.zIndex = '9999';
    alert.innerHTML = `
        ${escapeHtml(message)}
        <button type="button" class="btn-close" data-bs-dismiss="alert"></button>
    `;
    document.body.appendChild(alert);
    setTimeout(() => alert.remove(), timeoutDuration);
}

function showError(message) {
    showAlert(message, 'error', 5000);
}

function showSuccess(message) {
    showAlert(message, 'success', 3000);
}

function showLoadingIndicator(show = true) {
    const indicator = document.getElementById('loadingIndicator');
    if (indicator) {
        indicator.style.display = show ? 'block' : 'none';
    }
}

function showEndOfList(show = true) {
    const message = document.getElementById('endOfListMessage');
    if (message) {
        message.style.display = show ? 'block' : 'none';
    }
}

function showRateLimitWarning() {
    const now = Date.now();
    const cooldownMs = 60000;  // 1 minute cooldown between warnings
    
    // Only show if enough time has passed since last warning
    if (now - lastRateLimitWarningTime >= cooldownMs) {
        lastRateLimitWarningTime = now;
        
        const alert = document.createElement('div');
        alert.className = 'alert alert-warning alert-dismissible fade show position-fixed top-0 start-50 translate-middle-x mt-3';
        alert.style.zIndex = '9999';
        alert.innerHTML = `
            <strong>⚠️ Rate Limit Reached:</strong> The AI service has paused requests. Processing will resume automatically.
            <button type="button" class="btn-close" data-bs-dismiss="alert"></button>
        `;
        document.body.appendChild(alert);
        setTimeout(() => alert.remove(), 6000);  // Auto-dismiss after 6 seconds
    }
}

function escapeHtml(text) {
    const div = document.createElement('div');
    div.textContent = text;
    // Also escape quotes: the result is interpolated into double-quoted HTML attributes (alt, title)
    return div.innerHTML.replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}

function formatBytes(bytes) {
    if (!bytes && bytes !== 0) return '';
    const mb = bytes / 1024 / 1024;
    return mb.toFixed(2) + ' MiB';
}

function truncateFilename(name, maxLen) {
    if (!name) return '';
    if (name.length <= maxLen) return name;
    return name.substring(0, maxLen - 3) + '...';
}

async function getPhashStatus() {
    try {
        const response = await fetch('/memes/phash-status');
        const data = await response.json();
        return data;
    } catch (error) {
        console.error('Error getting phash status:', error);
        return null;
    }
}

async function recalculatePhash(memeId) {
    if (!confirm('Recalculate perceptual hash for this meme? This may take a moment.')) {
        return;
    }
    
    try {
        const response = await fetch(`/memes/${memeId}/recalculate-phash`, {
            method: 'POST'
        });
        
        const data = await response.json();
        
        if (data.status === 'ok') {
            showSuccess(`Phash calculated: ${data.phash}`);
            loadMemes();
        } else {
            showError(`Failed: ${data.message} (data size: ${data.data_size})`);
        }
    } catch (error) {
        console.error('Error recalculating phash:', error);
        showError('Failed to recalculate phash');
    }
}

// id -> display name for the rows of the open deduplication panel (used in confirm dialogs)
let dedupNames = {};

async function openDeduplicationPanel(memeId) {
    try {
        const response = await fetch(`/memes/${memeId}/duplicates`);
        const data = await response.json();
        
        if (!data.duplicates || data.duplicates.length === 0) {
            showAlert('No duplicates found for this meme', 'error');
            return;
        }
        
        const modalContent = document.getElementById('deduplicationContent');

        const allMemes = [data.primary, ...data.duplicates];
        dedupNames = Object.fromEntries(allMemes.map(m => [m.id, m.filename]));

        let html = '';
        html += '<div class="dedup-panel">';
        html += `<h6 class="mb-2">Found ${allMemes.length - 1} Similar Meme(s)</h6>`;
        html += '<p class="small text-muted mb-3">Select rows to operate on. Choose the primary to keep; checked rows will be deleted unless they are the primary.</p>';

        html += '<div class="table-responsive">';
        html += '<table class="table table-hover">';
        html += '<thead class="table-dark"><tr>';
        html += '<th style="width:48px;"></th>';
        html += '<th>File</th>';
        html += '<th style="width:160px;">Actions</th>';
        html += '</tr></thead><tbody>';

        allMemes.forEach((meme, idx) => {
            const isPrimary = idx === 0;
            const similarity = isPrimary ? 0 : (64 - (meme.similarity || 0));
            const similarityPercent = isPrimary ? 100 : Math.round((similarity / 64) * 100);

            html += '<tr>';
            html += `<td class="align-middle text-center">`;
            html += `<input class="form-check-input" type="radio" name="primaryMeme" value="${meme.id}" ${isPrimary ? 'checked' : ''}>`;
            html += `</td>`;

            html += '<td class="align-middle">';
            html += `<div class="d-flex align-items-center gap-3">`;
            html += `<img src="${meme.preview_url}" style="height:60px; width:80px; object-fit:cover; border-radius:6px;" alt="preview">`;
            html += `<div class="flex-grow-1">`;
            html += `<a href="#" onclick="openMemeDetail('${meme.id}'); return false;" class="fw-semibold">${escapeHtml(truncateFilename(meme.filename, 60))}</a>`;
            html += `<div class="small text-muted">${escapeHtml(meme.path || '')}</div>`;
            if (!isPrimary) {
                html += `<div class="mt-1 d-flex align-items-center gap-2">`;
                html += `<span class="badge bg-info">Match: ${similarityPercent}%</span>`;
                html += `<div class="form-check form-check-inline mb-0">`;
                html += `<input class="form-check-input" type="checkbox" name="includeMeta" value="${meme.id}" id="meta${idx}" checked>`;
                html += `<label class="form-check-label small" for="meta${idx}">Include metadata</label>`;
                html += `</div>`;
                html += `</div>`;
            } else {
                html += `<div class="mt-1"><strong class="text-success">✓ Keep (Primary)</strong></div>`;
            }
            html += `</div></div>`;
            html += '</td>';

            html += '<td class="align-middle">';
            html += `<div class="d-flex gap-2 justify-content-end">`;
            html += `<button class="btn btn-sm btn-danger" onclick="deleteDuplicateRow('${meme.id}')">Delete</button>`;
            html += `<button class="btn btn-sm btn-primary" onclick="mergeSingleDuplicate('${meme.id}')">Merge</button>`;
            html += `</div>`;
            html += '</td>';
            html += '</tr>';
        });

        html += '</tbody></table></div>';

        html += '<div class="mt-3 d-flex gap-2 justify-content-start">';
        html += `<button class="btn btn-danger" onclick="confirmMergeDuplicates('${memeId}')">Merge Selected</button>`;
        html += `<button class="btn btn-warning" onclick="markNotDuplicate('${memeId}')">Mark as Not Duplicate</button>`;
        html += `<button class="btn btn-secondary" data-bs-dismiss="modal">Cancel</button>`;
        html += '</div>';

        html += '</div>';

        modalContent.innerHTML = html;
        
        // Get or create deduplication modal instance
        const dedupModalElement = document.getElementById('deduplicationModal');
        let dedupModal = bootstrap.Modal.getInstance(dedupModalElement);
        if (!dedupModal) {
            dedupModal = new bootstrap.Modal(dedupModalElement, {
                backdrop: true,
                keyboard: true,
                focus: true
            });
        }
        dedupModal.show();
    } catch (error) {
        console.error('Error loading duplicates:', error);
        showAlert('Failed to load duplicates', 'error');
    }
}

async function confirmMergeDuplicates(oldPrimaryId) {
    // Cache DOM queries
    const primaryRadios = document.querySelectorAll('input[name="primaryMeme"]');
    const selectedPrimary = document.querySelector('input[name="primaryMeme"]:checked')?.value;

    if (!selectedPrimary) {
        showAlert('Please select a file to keep as primary', 'error');
        return;
    }

    const checked = Array.from(document.querySelectorAll('input.select-dup:checked'))
        .map(cb => cb.value);

    const duplicateIds = checked.filter(f => f !== selectedPrimary);

    if (duplicateIds.length === 0) {
        const allIds = Array.from(primaryRadios).map(rb => rb.value);
        const fallback = allIds.filter(f => f !== selectedPrimary);
        if (fallback.length === 0) {
            showAlert('Nothing to merge - only one meme in group', 'error');
            return;
        }
        if (!confirm('No rows selected — delete ALL ' + fallback.length + ' duplicate file(s)? This cannot be undone.')) {
            return;
        }
        duplicateIds.splice(0, duplicateIds.length, ...fallback);
    } else {
        if (!confirm('Delete ' + duplicateIds.length + ' selected duplicate file(s)? This cannot be undone.')) {
            return;
        }
    }

    const metadataSources = Array.from(document.querySelectorAll('input[name="includeMeta"]:checked'))
        .map(cb => cb.value)
        .filter(fn => fn !== selectedPrimary);

    await mergeDuplicates(selectedPrimary, duplicateIds, metadataSources);
}

async function mergeDuplicates(primaryId, duplicateIds, metadataSources) {
    try {
        const body = {
            primary_id: primaryId,
            duplicate_ids: duplicateIds,
            merge_metadata: true
        };
        if (Array.isArray(metadataSources) && metadataSources.length > 0) {
            body.metadata_sources = metadataSources;
        }

        const response = await fetch('/memes/merge-duplicates', {
            method: 'POST',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify(body)
        });

        if (!response.ok) {
            const err = await response.json().catch(() => ({}));
            throw new Error(err.detail || 'Merge failed');
        }

        showAlert('Duplicates merged successfully!', 'success');
        try {
            const dedupEl = document.getElementById('deduplicationModal');
            const dedupInstance = dedupEl && bootstrap && bootstrap.Modal ? bootstrap.Modal.getInstance(dedupEl) : null;
            if (dedupInstance && typeof dedupInstance.hide === 'function') dedupInstance.hide();

            const memeEl = document.getElementById('memeModal');
            const memeInstance = memeEl && bootstrap && bootstrap.Modal ? bootstrap.Modal.getInstance(memeEl) : null;
            if (memeInstance && typeof memeInstance.hide === 'function') memeInstance.hide();
        } catch (e) {
            console.debug('No modals to hide on this page');
        }
        
        const isDuplicatesPage = window.location.pathname.includes('/duplicates');
        if (isDuplicatesPage) {
            setTimeout(() => location.reload(), 400);
        } else {
            loadMemes();
            checkDuplicatesButton();
        }
    } catch (error) {
        console.error('Error merging duplicates:', error);
        showAlert('Failed to merge duplicates: ' + (error.message || ''), 'error');
    }
}

function deleteDuplicateRow(memeId) {
    if (!confirm('Delete "' + (dedupNames[memeId] || memeId) + '" permanently?')) return;
    fetch(`/memes/${memeId}`, { 
        method: 'DELETE',
        headers: getSecurityHeaders()
    })
        .then(resp => {
            if (!resp.ok) throw new Error('Delete failed');
            showAlert('File deleted', 'success');
            const rows = Array.from(document.querySelectorAll('input.select-dup'));
            for (const cb of rows) {
                if (cb.value === memeId) {
                    cb.closest('tr')?.remove();
                    break;
                }
            }
            loadMemes();
        })
        .catch(err => { console.error(err); showAlert('Failed to delete', 'error'); });
}

async function mergeSingleDuplicate(memeId) {
    // Cache DOM queries
    const primaryRadios = document.querySelectorAll('input[name="primaryMeme"]');
    const selectedPrimary = document.querySelector('input[name="primaryMeme"]:checked')?.value;
    const primary = selectedPrimary || primaryRadios[0]?.value;
    
    if (!primary) { showAlert('No primary selected', 'error'); return; }

    if (!confirm('Merge "' + (dedupNames[memeId] || memeId) + '" into "' + (dedupNames[primary] || primary) + '"?')) return;

    const metaCheckbox = Array.from(document.querySelectorAll('input[name="includeMeta"]')).find(cb => cb.value === memeId);
    const metadataSources = metaCheckbox && metaCheckbox.checked ? [memeId] : [];

    await mergeDuplicates(primary, [memeId], metadataSources);
}

function cssEscape(s) {
    return s.replace(/"/g, '\\"').replace(/'/g, "\\'");
}

async function markNotDuplicate(memeId) {
    if (!confirm('Mark this meme as not a duplicate? It will not appear in duplicate groups.')) {
        return;
    }
    
    try {
        const response = await fetch(`/memes/${memeId}/mark-not-duplicate`, {
            method: 'POST'
        });
        
        if (!response.ok) throw new Error('Failed to mark');
        
        showAlert('Meme marked as not a duplicate', 'success');
        bootstrap.Modal.getInstance(document.getElementById('deduplicationModal')).hide();
        loadMemes();
    } catch (error) {
        console.error('Error marking not duplicate:', error);
        showAlert('Failed to mark as not duplicate', 'error');
    }
}

async function showDuplicatesList() {
    const panel = document.getElementById('duplicatesListPanel');
    const content = document.getElementById('duplicatesListContent');
    
    panel.style.display = 'block';
    content.innerHTML = '<div class="spinner-border spinner-border-sm" role="status"><span class="visually-hidden">Loading...</span></div>';
    
    try {
        const response = await fetch('/memes/duplicates-by-group');
        const data = await response.json();
        
        if (!data.groups || data.groups.length === 0) {
            content.innerHTML = '<p class="text-muted">No duplicate groups found.</p>';
            return;
        }
        
        let html = `<p class="mb-3"><strong>Found ${data.total_groups} duplicate group(s)</strong></p>`;
        
        data.groups.forEach((group, groupIdx) => {
            html += `<div class="border rounded p-3 mb-3 bg-light">`;
            html += `<h6>Group ${group.group_id + 1}: ${group.count} meme(s)</h6>`;
            html += `<div class="row g-2">`;
            
            group.memes.forEach((meme) => {
                html += `<div class="col-md-6 col-lg-4">`;
                html += `<div class="border rounded p-2 bg-white text-center">`;
                html += `<img src="${meme.preview_url}" style="height: 100px; object-fit: contain; margin-bottom: 8px;" alt="Meme">`;
                html += `<p class="small text-truncate mb-1" title="${escapeHtml(meme.filename)}">`;
                html += `${escapeHtml(meme.filename.substring(0, 30))}${meme.filename.length > 30 ? '...' : ''}`;
                html += `</p>`;
                html += `<button class="btn btn-xs btn-sm btn-warning" onclick="openMemeDetail('${meme.id}')">View</button>`;
                html += `</div></div>`;
            });
            
            html += `</div></div>`;
        });
        
        content.innerHTML = html;
    } catch (error) {
        console.error('Error loading duplicates:', error);
        content.innerHTML = `<p class="text-danger">Error loading duplicates: ${error.message}</p>`;
    }
}

async function checkDuplicatesButton() {
    try {
        const viewBtn = document.getElementById('viewDuplicatesBtn');
        if (!viewBtn) return;
        const resp = await fetch('/memes/duplicates-by-group');
        if (!resp.ok) return;
        const data = await resp.json();
        if (data && data.total_groups > 0) {
            viewBtn.style.display = 'inline-block';
        } else {
            viewBtn.style.display = 'none';
        }
    } catch (e) {
        console.debug('checkDuplicatesButton failed', e);
    }
    
    // Also check for pending memes
    try {
        const pendingBtn = document.getElementById('viewPendingBtn');
        if (!pendingBtn) return;
        const resp = await fetch('/api/pending-memes');
        if (!resp.ok) return;
        const data = await resp.json();
        if (data && data.length > 0) {
            pendingBtn.style.display = 'inline-block';
            pendingBtn.textContent = `⏳ Pending Memes (${data.length})`;
        } else {
            pendingBtn.style.display = 'none';
        }
    } catch (e) {
        console.debug('checkPendingButton failed', e);
    }
}

function showDeduplicationModal() {
    openDeduplicationPanel(currentMemeId);
}

async function markRemoved() {
    if (!currentMemeId) return;
    try {
        const response = await fetch(`/memes/${currentMemeId}`, {
            method: 'DELETE'
        });
        if (response.ok) {
            showSuccess('Meme marked as removed');
            bootstrap.Modal.getInstance(document.getElementById('memeModal')).hide();
            loadMemes();
        } else {
            showError('Failed to mark meme as removed');
        }
    } catch (error) {
        console.error('Error removing meme:', error);
        showError('Failed to remove meme');
    }
}

document.addEventListener('DOMContentLoaded', function() {
    console.log('DOM Content Loaded');
    
    // Set up video autoplay/stop listeners for the modal (with proper cleanup)
    const memeModalEl = document.getElementById('memeModal');
    if (memeModalEl) {
        const onHideHandler = function() {
            try {
                const video = document.getElementById('memeVideo');
                const videoSource = document.getElementById('memeVideoSource');
                if (video) {
                    video.pause();
                    video.currentTime = 0;
                    if (videoSource) {
                        videoSource.src = "";
                        video.load(); // Essential to unload the previous video
                    }
                }
            } catch (e) {
                console.error('Error in hide handler:', e);
            }
        };
        
        // Use a custom property to track if listeners were already added
        if (!memeModalEl._listenersAdded) {
            memeModalEl.addEventListener('hide.bs.modal', onHideHandler);
            memeModalEl._listenersAdded = true;
        }
    }
    
    // Set up listeners for simple preview modal
    const simpleModalEl = document.getElementById('memeSimplePreviewModal');
    if (simpleModalEl) {
        const onHideSimpleHandler = function() {
            try {
                const video = document.getElementById('simpleMemeVideo');
                const videoSource = document.getElementById('simpleMemeVideoSource');
                if (video) {
                    video.pause();
                    video.currentTime = 0;
                    if (videoSource) {
                        videoSource.src = "";
                        video.load();
                    }
                }
            } catch (e) {
                console.error('Error in simple hide handler:', e);
            }
        };
        if (!simpleModalEl._listenersAdded) {
            simpleModalEl.addEventListener('hide.bs.modal', onHideSimpleHandler);
            simpleModalEl._listenersAdded = true;
        }
    }
    
    // Initialize auth state (show/hide login buttons)
    initializeAuthState();
    
    if (document.getElementById('memesContainer')) {
        console.log('Calling loadMemes');
        loadMemes();
        checkDuplicatesButton();
    } else {
        console.log('memesContainer not present — skipping loadMemes');
    }
}, { once: true });

async function showPromptModal() {
    const promptModal = new bootstrap.Modal(document.getElementById('promptModal'));
    
    try {
        const response = await fetch('/api/prompt');
        const data = await response.json();
        
        document.getElementById('promptTextarea').value = data.prompt;
        document.getElementById('promptSource').textContent = data.source === 'custom' ? 'Custom Prompt' : 'Default Prompt';
        document.getElementById('promptSource').className = `badge ${data.source === 'custom' ? 'bg-warning' : 'bg-info'}`;
    } catch (error) {
        console.error('Error loading prompt:', error);
        alert('Failed to load prompt');
    }
    
    promptModal.show();
}

async function savePrompt() {
    const promptText = document.getElementById('promptTextarea').value.trim();
    
    if (!promptText) {
        alert('Prompt cannot be empty');
        return;
    }
    
    try {
        const response = await fetch('/api/prompt', {
            method: 'POST',
            headers: getSecurityHeaders(),
            body: JSON.stringify({ prompt: promptText })
        });
        
        if (!response.ok) {
            throw new Error('Failed to save prompt');
        }
        
        const data = await response.json();
        alert('Prompt saved successfully!');
        document.getElementById('promptSource').textContent = 'Custom Prompt';
        document.getElementById('promptSource').className = 'badge bg-warning';
        
        const promptModal = bootstrap.Modal.getInstance(document.getElementById('promptModal'));
        promptModal.hide();
    } catch (error) {
        console.error('Error saving prompt:', error);
        alert('Failed to save prompt');
    }
}

async function logout() {
    if (confirm('Are you sure you want to logout?')) {
        try {
            const response = await fetch('/auth/logout', {
                method: 'POST',
                headers: getSecurityHeaders()
            });
            
            if (response.ok) {
                window.location.href = '/login';
            } else {
                console.error('Logout failed:', response.status);
                alert('Failed to logout');
            }
        } catch (error) {
            console.error('Logout error:', error);
            alert('Error during logout');
        }
    }
}

// ======================== Scroll-to-Top Button ========================

function scrollToTop() {
    window.scrollTo({ top: 0, behavior: 'smooth' });
}

window.addEventListener('scroll', () => {
    const btn = document.getElementById('scrollToTopBtn');
    if (btn) {
        if (window.scrollY > 300) {
            btn.classList.add('show');
        } else {
            btn.classList.remove('show');
        }
    }
});

// ======================== Modal Event Listeners ========================

// Listen for modal show event to load meme data
document.addEventListener('DOMContentLoaded', function() {
    const memeModal = document.getElementById('memeModal');
    if (memeModal) {
        memeModal.addEventListener('show.bs.modal', function(event) {
            // Get the button/element that triggered the modal
            const button = event.relatedTarget;
            if (button) {
                const memeId = button.getAttribute('data-meme-id');
                if (memeId) {
                    viewMeme(memeId);
                }
            }
        });
    }
});
