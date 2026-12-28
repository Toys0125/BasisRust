"""Shared strict PGO validation: original quality gates plus native admission telemetry."""

import math

from harness.analysis import Capture, interpolate_health_counter, summarize_capture

COUNTERS = ('admittedRecipientMessages', 'rejectedRecipientMessages', 'enqueuedMessages',
            'dequeuedMessages', 'attemptedRecipientMessages', 'staleRecipientMessages',
            'sendErrors', 'enqueueErrors', 'queueBackpressure', 'fanoutBackpressure', 'sentDatagrams')


def admission_metrics(samples, start, end, limit):
    seconds = end - start
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError('Invalid fixed measurement window')
    rows = [sample['health']['extended']['sceneBatch'] for sample in samples]
    if len(rows) < 2 or not all(isinstance(row, dict) for row in rows):
        raise ValueError('Missing native Scene admission telemetry')
    for row in rows:
        if row['peerQueueLimit'] != limit:
            raise ValueError('Scene queue limit differs from selected arm')
        for key in (*COUNTERS, 'pendingRecipientMessages', 'peakPeerPendingMessages'):
            if isinstance(row[key], bool) or not isinstance(row[key], int) or row[key] < 0:
                raise ValueError('Invalid Scene counter: ' + key)
    for first, last in zip(rows, rows[1:]):
        if any(last[key] < first[key] for key in COUNTERS):
            raise ValueError('Scene admission counter reset')
    deltas = {key: interpolate_health_counter(samples, end, 'sceneBatch', key)
                   - interpolate_health_counter(samples, start, 'sceneBatch', key)
              for key in COUNTERS}
    metrics = {
        'scene_peer_rejected_recipient_messages_per_second': deltas['rejectedRecipientMessages'] / seconds,
        'scene_peer_admitted_recipient_messages_per_second': deltas['admittedRecipientMessages'] / seconds,
        'scene_peer_peak_pending_messages': max(row['peakPeerPendingMessages'] for row in rows),
        'scene_peer_pending_recipient_messages_max': max(row['pendingRecipientMessages'] for row in rows),
    }
    offered = deltas['admittedRecipientMessages'] + deltas['rejectedRecipientMessages']
    metrics['scene_peer_admission_ratio'] = deltas['admittedRecipientMessages'] / offered if offered else 0
    checks = {
        'scene_admission_telemetry': True,
        'zero_scene_peer_rejections': all(row['rejectedRecipientMessages'] == 0 for row in rows),
        'scene_peer_queue_bound': limit == 0 or metrics['scene_peer_peak_pending_messages'] <= limit,
        'zero_scene_relay_errors': all(row['enqueueErrors'] == row['sendErrors'] == 0 for row in rows),
        'zero_scene_stale_recipients': all(row['staleRecipientMessages'] == 0 for row in rows),
    }
    return metrics, checks, deltas

UPLOAD_COUNTERS = ('acceptedMessages', 'acceptedBytes', 'rejectedMessages', 'rejectedBytes',
            'reliableRejections', 'oversizedReliableMessages', 'imageExemptMessages', 'imageExemptBytes')


def upload_metrics(samples, start, end, limit, clients):
    seconds = end-start
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError('Invalid fixed measurement window')
    rows = [sample['health']['extended']['uploadBudget'] for sample in samples]
    if len(rows) < 2:
        raise ValueError('Insufficient native upload telemetry')
    for row in rows:
        if row['bytesPerSecondPerPlayer'] != limit or row['burstSeconds'] != 2:
            raise ValueError('Upload budget differs from selected arm')
        for key in UPLOAD_COUNTERS:
            if isinstance(row[key], bool) or not isinstance(row[key], int) or row[key] < 0:
                raise ValueError('Invalid upload counter: '+key)
    for first,last in zip(rows, rows[1:]):
        if any(last[key]<first[key] for key in UPLOAD_COUNTERS):
            raise ValueError('Upload counter reset')
    deltas = {key: interpolate_health_counter(samples,end,'uploadBudget',key)
                  - interpolate_health_counter(samples,start,'uploadBudget',key) for key in UPLOAD_COUNTERS}
    metrics = {'upload_'+key+'_per_second':value/seconds for key,value in deltas.items()}
    metrics['upload_accepted_bytes_per_client_per_second'] = deltas['acceptedBytes']/seconds/clients
    # Readable aliases in reports/controllers; native field names remain in deltas.
    metrics['upload_rejected_messages_per_second'] = deltas['rejectedMessages']/seconds
    checks = {'upload_telemetry':True,
              'positive_upload_input':deltas['acceptedBytes']>0 and deltas['acceptedMessages']>0,
              'zero_upload_rejections':all(row['rejectedMessages']==row['rejectedBytes']==row['reliableRejections']==0 for row in rows),
              'no_oversized_reliable_workload':all(row['oversizedReliableMessages']==0 for row in rows),
              'no_image_workload':all(row['imageExemptMessages']==row['imageExemptBytes']==0 for row in rows)}
    return metrics,checks,deltas


IMAGE_FIELDS = ('egressDroppedMessages', 'egressDroppedBytes', 'cachedImages', 'completeImages', 'cacheBytes')


def image_observations(samples):
    rows = [sample['health']['extended']['images'] for sample in samples]
    if not rows or any(type(row[key]) is not int or row[key] < 0 for row in rows for key in IMAGE_FIELDS):
        raise ValueError('Invalid image telemetry')
    return {'available': True, 'first': rows[0], 'last': rows[-1],
            'max': {key: max(row[key] for row in rows) for key in IMAGE_FIELDS}}


def summarize_pgo(path, experiment, entry):
    """Apply all native gates to the same samples and the selected frozen server."""
    capture = Capture.load(path)
    frozen = experiment['frozen']
    chosen = dict(experiment, frozen=dict(frozen, server=frozen[entry['variant']]))
    result = summarize_capture(capture, chosen, entry)
    result['original_checks'] = dict(result['checks'])
    result['original_valid'] = result['valid']

    window = (capture.samples, capture.meta['window_start_monotonic'], capture.meta['window_end_monotonic'])
    settings = entry['server_settings']
    for name, (metrics, checks, deltas) in (
        ('scene_admission', admission_metrics(*window, int(settings['BASIS_SCENE_PEER_QUEUE_LIMIT']))),
        ('upload', upload_metrics(*window, int(settings['MaxUploadBytesPerSecondPerPlayer']),
                                  experiment['workload']['clients'])),
    ):
        result['metrics'].update(metrics)
        result['checks'].update(checks)
        result[name + '_window_deltas'] = deltas

    images = image_observations(capture.samples)
    result['image_observations'] = images
    exit_code = capture.meta['server_exit_code']
    result['checks']['clean_native_server_shutdown'] = type(exit_code) is int and exit_code == 0
    result['checks']['no_image_drops_or_cache_work'] = not any(images['max'].values())
    result['valid'] = all(result['checks'].values())
    return result
