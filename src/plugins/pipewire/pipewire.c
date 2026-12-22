/*  XMMS2 - X Music Multiplexer System
 *  Copyright (C) 2003-2023 XMMS2 Team
 *
 *  PLUGINS ARE NOT CONSIDERED TO BE DERIVED WORK !!!
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 *  This library is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 *  Lesser General Public License for more details.
 */

#include <xmms/xmms_outputplugin.h>
#include <xmms/xmms_log.h>

#include <math.h>
#include <string.h>

#include <glib.h>

#include <pipewire/pipewire.h>
#include <spa/param/audio/format-utils.h>
#include <spa/param/props.h>
#include <spa/utils/result.h>

/*
 * PipeWire is a pull driven audio system: it asks the client for data via
 * the stream's process callback, which runs with the thread loop locked.
 * XMMS2 provides a ring buffer that the decoding pipeline fills, but
 * #xmms_output_read may block, and calls back into the output core (and from
 * there into this plugin) on song changes and at end of stream. It must
 * therefore never be called with the thread loop locked.
 *
 * So this plugin uses the event driven (status) output model with a feeder
 * thread in between: the feeder pulls converted samples out of XMMS2 into a
 * small FIFO, and the process callback only ever copies from that FIFO. For
 * the same reason, the PipeWire callbacks never call into the output core;
 * errors are handed over to the main loop.
 *
 * Locking order: (XMMS2 output locks) > thread loop > fifo_mutex.
 *
 * XMMS2 can only convert to mono and stereo, so we always render stereo and
 * leave it to PipeWire to map that to the sink's layout. The sample rate is
 * negotiated: a first stream is connected without a rate to find out which
 * one PipeWire prefers, and is then replaced by one with that rate fixed. The
 * format advertised to XMMS2 thus stays valid if the sink changes later on.
 *
 * That stream is connected inactive and only activated while XMMS2 is
 * playing. An active stream keeps its node running, which keeps the sink
 * (and the underlying device) from going idle and suspending, so pushing
 * silence while paused or stopped would keep the audio hardware powered up
 * for as long as the daemon runs.
 */

/*
 * Defines
 */

#define XMMS_PIPEWIRE_DEFAULT_NAME "XMMS2"

/* Only used if negotiation does not report a rate in time. */
#define XMMS_PIPEWIRE_FALLBACK_RATE 48000

#define XMMS_PIPEWIRE_CHANNELS 2
#define XMMS_PIPEWIRE_STRIDE \
	((gint) sizeof (xmms_samplefloat_t) * XMMS_PIPEWIRE_CHANNELS)

/* How long to wait for the sample rate to be negotiated, in seconds. */
#define XMMS_PIPEWIRE_NEGOTIATE_TIMEOUT 5

/* Number of bytes the feeder reads at a time. */
#define XMMS_PIPEWIRE_CHUNK 4096

/* The most we hand to PipeWire at once; its largest default quantum. */
#define XMMS_PIPEWIRE_MAX_REQUEST (8192 * XMMS_PIPEWIRE_STRIDE)

/* The feeder tries to keep twice the last request in the FIFO, but at least
 * the minimum fill. */
#define XMMS_PIPEWIRE_MIN_FILL (4096 * XMMS_PIPEWIRE_STRIDE)
#define XMMS_PIPEWIRE_FIFO_SIZE \
	(2 * XMMS_PIPEWIRE_MAX_REQUEST + XMMS_PIPEWIRE_CHUNK)

/*
 * Type definitions
 */

typedef struct {
	xmms_output_t *output;

	/* The members below are guarded by the thread loop lock. */
	struct pw_thread_loop *loop;
	struct pw_stream *stream;

	/* Negotiated sample rate, 0 until it is known. */
	gint samplerate;

	/* The stream is unusable and has to be connected again. */
	gboolean lost;
	/* An error was reported while waiting for negotiation. */
	gboolean error;
	/* The stored volume was applied to the current stream. */
	gboolean volume_applied;

	/* Main loop source that stops playback after an error. */
	GSource *stop_source;

	/* Accessed atomically. */
	gint volume;

	GThread *feeder;

	/* The members below are guarded by fifo_mutex. */
	GMutex fifo_mutex;
	GCond fifo_cond;
	guint8 *fifo;
	gint fifo_pos;
	gint fifo_fill;
	gint fifo_target;
	/* Bumped to make the feeder drop data it is currently reading. */
	guint fifo_serial;
	/* XMMS2 is playing, so the feeder should read. */
	gboolean running;
	/* End of stream was reached; play what is left in the FIFO. */
	gboolean draining;
	gboolean quit;
} xmms_pipewire_data_t;

/*
 * Function prototypes
 */

static gboolean xmms_pipewire_plugin_setup (xmms_output_plugin_t *plugin);
static gboolean xmms_pipewire_new (xmms_output_t *output);
static void xmms_pipewire_destroy (xmms_output_t *output);
static gboolean xmms_pipewire_status (xmms_output_t *output,
                                      xmms_playback_status_t status);
static void xmms_pipewire_flush (xmms_output_t *output);
static guint xmms_pipewire_latency_get (xmms_output_t *output);
static gboolean xmms_pipewire_volume_set (xmms_output_t *output,
                                          const gchar *channel, guint volume);
static gboolean xmms_pipewire_volume_get (xmms_output_t *output,
                                          const gchar **names, guint *values,
                                          guint *num_channels);

static gboolean xmms_pipewire_connect (xmms_pipewire_data_t *data);
static void xmms_pipewire_disconnect (xmms_pipewire_data_t *data);
static void xmms_pipewire_apply_volume (xmms_pipewire_data_t *data);
static void xmms_pipewire_cancel_stop (xmms_pipewire_data_t *data);
static gpointer xmms_pipewire_feeder (gpointer arg);

static void xmms_pipewire_on_process (void *userdata);
static void xmms_pipewire_on_drained (void *userdata);
static void xmms_pipewire_on_param_changed (void *userdata, uint32_t id,
                                            const struct spa_pod *param);
static void xmms_pipewire_on_control_info (void *userdata, uint32_t id,
                                           const struct pw_stream_control *control);
static void xmms_pipewire_on_state_changed (void *userdata,
                                            enum pw_stream_state old,
                                            enum pw_stream_state state,
                                            const char *error);

static const struct pw_stream_events stream_events = {
	PW_VERSION_STREAM_EVENTS,
	.state_changed = xmms_pipewire_on_state_changed,
	.control_info = xmms_pipewire_on_control_info,
	.param_changed = xmms_pipewire_on_param_changed,
	.process = xmms_pipewire_on_process,
	.drained = xmms_pipewire_on_drained,
};

/*
 * Plugin header
 */

XMMS_OUTPUT_PLUGIN_DEFINE ("pipewire", "PipeWire Output", XMMS_VERSION,
                           "Output to a PipeWire server",
                           xmms_pipewire_plugin_setup);

static gboolean
xmms_pipewire_plugin_setup (xmms_output_plugin_t *plugin)
{
	xmms_output_methods_t methods;

	XMMS_OUTPUT_METHODS_INIT (methods);

	methods.new = xmms_pipewire_new;
	methods.destroy = xmms_pipewire_destroy;
	methods.status = xmms_pipewire_status;
	methods.flush = xmms_pipewire_flush;
	methods.latency_get = xmms_pipewire_latency_get;
	methods.volume_set = xmms_pipewire_volume_set;
	methods.volume_get = xmms_pipewire_volume_get;

	xmms_output_plugin_methods_set (plugin, &methods);

	xmms_output_plugin_config_property_register (plugin, "name",
	                                             XMMS_PIPEWIRE_DEFAULT_NAME,
	                                             NULL, NULL);
	xmms_output_plugin_config_property_register (plugin, "target", "",
	                                             NULL, NULL);
	xmms_output_plugin_config_property_register (plugin, "volume", "100",
	                                             NULL, NULL);

	return TRUE;
}

/*
 * Member functions
 */

static void
xmms_pipewire_data_free (xmms_pipewire_data_t *data)
{
	if (data->feeder) {
		g_mutex_lock (&data->fifo_mutex);
		data->quit = TRUE;
		g_cond_signal (&data->fifo_cond);
		g_mutex_unlock (&data->fifo_mutex);
		g_thread_join (data->feeder);
	}

	if (data->loop) {
		pw_thread_loop_stop (data->loop);
		xmms_pipewire_disconnect (data);
		xmms_pipewire_cancel_stop (data);
		pw_thread_loop_destroy (data->loop);
	}

	pw_deinit ();

	g_cond_clear (&data->fifo_cond);
	g_mutex_clear (&data->fifo_mutex);
	g_free (data->fifo);
	g_free (data);
}

static gboolean
xmms_pipewire_new (xmms_output_t *output)
{
	xmms_pipewire_data_t *data;
	xmms_config_property_t *cv;
	gboolean ok;

	g_return_val_if_fail (output, FALSE);

	data = g_new0 (xmms_pipewire_data_t, 1);
	data->output = output;

	cv = xmms_output_config_lookup (output, "volume");
	data->volume = CLAMP (xmms_config_property_get_int (cv), 0, 100);

	g_mutex_init (&data->fifo_mutex);
	g_cond_init (&data->fifo_cond);
	data->fifo = g_malloc (XMMS_PIPEWIRE_FIFO_SIZE);
	data->fifo_target = XMMS_PIPEWIRE_MIN_FILL;

	pw_init (NULL, NULL);

	data->loop = pw_thread_loop_new ("xmms2-pipewire", NULL);
	if (!data->loop) {
		xmms_log_error ("Could not create PipeWire thread loop");
		xmms_pipewire_data_free (data);
		return FALSE;
	}

	if (pw_thread_loop_start (data->loop) < 0) {
		xmms_log_error ("Could not start PipeWire thread loop");
		xmms_pipewire_data_free (data);
		return FALSE;
	}

	pw_thread_loop_lock (data->loop);

	/* Find out the preferred sample rate, which arrives asynchronously
	 * through param_changed. */
	ok = xmms_pipewire_connect (data);
	while (ok && data->samplerate == 0 && !data->error && !data->lost) {
		if (pw_thread_loop_timed_wait (data->loop,
		                               XMMS_PIPEWIRE_NEGOTIATE_TIMEOUT) != 0)
			break;
	}

	/* An error that doesn't affect the stream itself, such as there being
	 * no sink at the moment, is not fatal. */
	ok = ok && !data->lost;
	if (ok) {
		if (data->samplerate == 0) {
			data->samplerate = XMMS_PIPEWIRE_FALLBACK_RATE;
			xmms_log_info ("Sample rate not negotiated, using %d Hz",
			               data->samplerate);
		}

		/* Now connect with the rate fixed. */
		ok = xmms_pipewire_connect (data);
	}

	pw_thread_loop_unlock (data->loop);

	if (!ok) {
		xmms_pipewire_data_free (data);
		return FALSE;
	}

	xmms_output_private_data_set (output, data);
	xmms_output_format_add (output, XMMS_SAMPLE_FORMAT_FLOAT,
	                        XMMS_PIPEWIRE_CHANNELS, data->samplerate);

	data->feeder = g_thread_new ("x2 pw feeder", xmms_pipewire_feeder, data);

	return TRUE;
}

/*
 * Connect a new stream, replacing the current one if there is any. If the
 * sample rate is not known yet it is left for PipeWire to choose. Must be
 * called with the thread loop locked.
 */
static gboolean
xmms_pipewire_connect (xmms_pipewire_data_t *data)
{
	xmms_config_property_t *cv;
	const gchar *name, *target;
	struct pw_properties *props;
	struct spa_audio_info_raw info;
	const struct spa_pod *params[1];
	uint8_t buffer[1024];
	struct spa_pod_builder b = SPA_POD_BUILDER_INIT (buffer, sizeof (buffer));
	enum pw_stream_flags flags;
	int res;

	xmms_pipewire_disconnect (data);

	cv = xmms_output_config_lookup (data->output, "name");
	name = xmms_config_property_get_string (cv);
	if (!name || *name == '\0')
		name = XMMS_PIPEWIRE_DEFAULT_NAME;

	cv = xmms_output_config_lookup (data->output, "target");
	target = xmms_config_property_get_string (cv);
	if (target && *target == '\0')
		target = NULL;

	props = pw_properties_new (PW_KEY_MEDIA_TYPE, "Audio",
	                           PW_KEY_MEDIA_CATEGORY, "Playback",
	                           PW_KEY_MEDIA_ROLE, "Music",
	                           PW_KEY_APP_NAME, name,
	                           PW_KEY_NODE_NAME, name,
	                           NULL);
	if (target)
		pw_properties_set (props, PW_KEY_TARGET_OBJECT, target);

	data->stream = pw_stream_new_simple (pw_thread_loop_get_loop (data->loop),
	                                     name, props, &stream_events, data);
	if (!data->stream) {
		xmms_log_error ("Could not create PipeWire stream");
		return FALSE;
	}

	spa_zero (info);
	info.format = SPA_AUDIO_FORMAT_F32;
	info.rate = data->samplerate;
	info.channels = XMMS_PIPEWIRE_CHANNELS;
	info.position[0] = SPA_AUDIO_CHANNEL_FL;
	info.position[1] = SPA_AUDIO_CHANNEL_FR;
	params[0] = spa_format_audio_raw_build (&b, SPA_PARAM_EnumFormat, &info);

	/* Connect inactive, so that the node is not run until playback starts
	 * and an idle daemon lets the sink suspend. The format of an inactive
	 * stream isn't negotiated though, so the short-lived stream used to find
	 * out the sample rate has to be active. */
	flags = PW_STREAM_FLAG_AUTOCONNECT | PW_STREAM_FLAG_MAP_BUFFERS;
	if (data->samplerate != 0)
		flags |= PW_STREAM_FLAG_INACTIVE;

	res = pw_stream_connect (data->stream, PW_DIRECTION_OUTPUT, PW_ID_ANY,
	                         flags, params, 1);
	if (res < 0) {
		xmms_log_error ("Could not connect PipeWire stream: %s",
		                spa_strerror (res));
		xmms_pipewire_disconnect (data);
		return FALSE;
	}

	return TRUE;
}

/*
 * Destroy the stream, if any. Must be called with the thread loop locked or
 * stopped.
 */
static void
xmms_pipewire_disconnect (xmms_pipewire_data_t *data)
{
	struct pw_stream *stream = data->stream;

	/* Clear this first, so that the callbacks ignore the state changes. */
	data->stream = NULL;
	data->lost = FALSE;
	data->error = FALSE;
	data->volume_applied = FALSE;

	if (stream)
		pw_stream_destroy (stream);
}

static void
xmms_pipewire_destroy (xmms_output_t *output)
{
	xmms_pipewire_data_t *data;

	g_return_if_fail (output);
	data = xmms_output_private_data_get (output);
	g_return_if_fail (data);

	xmms_pipewire_data_free (data);
	xmms_output_private_data_set (output, NULL);
}

/*
 * Apply the stored volume to the stream. Must be called with the thread loop
 * locked.
 */
static void
xmms_pipewire_apply_volume (xmms_pipewire_data_t *data)
{
	float volumes[XMMS_PIPEWIRE_CHANNELS];
	float linear;
	gint i;

	/* PipeWire's channel volumes are linear, use a cubic mapping. */
	linear = g_atomic_int_get (&data->volume) / 100.0f;
	for (i = 0; i < XMMS_PIPEWIRE_CHANNELS; i++)
		volumes[i] = linear * linear * linear;

	data->volume_applied = TRUE;
	pw_stream_set_control (data->stream, SPA_PROP_channelVolumes,
	                       XMMS_PIPEWIRE_CHANNELS, volumes, 0);
}

/*
 * Throw away everything that is waiting to be played. Must be called with the
 * thread loop locked.
 */
static void
xmms_pipewire_drop (xmms_pipewire_data_t *data)
{
	g_mutex_lock (&data->fifo_mutex);
	data->fifo_pos = 0;
	data->fifo_fill = 0;
	data->draining = FALSE;
	/* When called from the feeder (by a hotspot in xmms_output_read) the
	 * data being read is already the new data, so keep that. */
	if (g_thread_self () != data->feeder)
		data->fifo_serial++;
	g_cond_signal (&data->fifo_cond);
	g_mutex_unlock (&data->fifo_mutex);

	if (data->stream)
		pw_stream_flush (data->stream, false);
}

static gboolean
xmms_pipewire_start (xmms_pipewire_data_t *data)
{
	gboolean draining;

	xmms_pipewire_cancel_stop (data);

	if (!data->stream || data->lost) {
		XMMS_DBG ("Reconnecting PipeWire stream");
		if (!xmms_pipewire_connect (data))
			return FALSE;
	}

	g_mutex_lock (&data->fifo_mutex);
	draining = data->draining;
	data->draining = FALSE;
	g_mutex_unlock (&data->fifo_mutex);

	/* Changing the active state also aborts a drain in progress. */
	if (draining)
		pw_stream_set_active (data->stream, false);

	if (pw_stream_set_active (data->stream, true) < 0) {
		xmms_log_error ("Could not activate PipeWire stream");
		return FALSE;
	}

	g_mutex_lock (&data->fifo_mutex);
	data->running = TRUE;
	g_cond_signal (&data->fifo_cond);
	g_mutex_unlock (&data->fifo_mutex);

	return TRUE;
}

/*
 * Deactivating the stream stops the process callback from being called at
 * all, which lets PipeWire park the node and eventually suspend the sink
 * instead of running it on silence.
 */
static void
xmms_pipewire_stop (xmms_pipewire_data_t *data, gboolean drop)
{
	g_mutex_lock (&data->fifo_mutex);
	data->running = FALSE;
	g_mutex_unlock (&data->fifo_mutex);

	if (data->stream)
		pw_stream_set_active (data->stream, false);

	if (drop)
		xmms_pipewire_drop (data);
}

static gboolean
xmms_pipewire_status (xmms_output_t *output, xmms_playback_status_t status)
{
	xmms_pipewire_data_t *data;
	xmms_config_property_t *cv;
	gboolean ret = TRUE;

	g_return_val_if_fail (output, FALSE);
	data = xmms_output_private_data_get (output);
	g_return_val_if_fail (data, FALSE);

	pw_thread_loop_lock (data->loop);

	if (status == XMMS_PLAYBACK_STATUS_PLAY) {
		ret = xmms_pipewire_start (data);
	} else if (status == XMMS_PLAYBACK_STATUS_PAUSE) {
		cv = xmms_config_lookup ("output.flush_on_pause");
		xmms_pipewire_stop (data, cv && xmms_config_property_get_int (cv));
	} else if (g_thread_self () == data->feeder) {
		/* xmms_output_read hit the end of the stream. The stream is
		 * deactivated once everything has been played. */
		g_mutex_lock (&data->fifo_mutex);
		data->running = FALSE;
		data->draining = TRUE;
		g_mutex_unlock (&data->fifo_mutex);
	} else {
		xmms_pipewire_stop (data, TRUE);
	}

	pw_thread_loop_unlock (data->loop);

	return ret;
}

static void
xmms_pipewire_flush (xmms_output_t *output)
{
	xmms_pipewire_data_t *data;

	g_return_if_fail (output);
	data = xmms_output_private_data_get (output);
	g_return_if_fail (data);

	pw_thread_loop_lock (data->loop);
	xmms_pipewire_drop (data);
	pw_thread_loop_unlock (data->loop);
}

/*
 * Number of bytes read from XMMS2 that have not been heard yet.
 */
static guint
xmms_pipewire_latency_get (xmms_output_t *output)
{
	xmms_pipewire_data_t *data;
	struct pw_time time;
	gint64 frames = 0;
	guint ret;

	g_return_val_if_fail (output, 0);
	data = xmms_output_private_data_get (output);
	g_return_val_if_fail (data, 0);

	pw_thread_loop_lock (data->loop);

	spa_zero (time);
	if (data->stream &&
	    pw_stream_get_time_n (data->stream, &time, sizeof (time)) == 0) {
		/* The delay is in units of the graph rate, the others are in
		 * samples of the stream. */
		if (time.rate.denom != 0)
			frames = time.delay * time.rate.num * data->samplerate /
			         time.rate.denom;
		frames += time.queued + time.buffered;
		/* Guard against bogus values, 10 s is more than any device has. */
		frames = CLAMP (frames, 0, 10 * (gint64) data->samplerate);
	}

	g_mutex_lock (&data->fifo_mutex);
	ret = data->fifo_fill + frames * XMMS_PIPEWIRE_STRIDE;
	g_mutex_unlock (&data->fifo_mutex);

	pw_thread_loop_unlock (data->loop);

	return ret;
}

/*
 * Thread that moves samples from XMMS2 to the FIFO.
 */
static gpointer
xmms_pipewire_feeder (gpointer arg)
{
	xmms_pipewire_data_t *data = arg;
	gchar buf[XMMS_PIPEWIRE_CHUNK];
	guint serial;
	gint len, pos, cnt;

	g_mutex_lock (&data->fifo_mutex);

	while (!data->quit) {
		if (!data->running || data->fifo_fill >= data->fifo_target) {
			g_cond_wait (&data->fifo_cond, &data->fifo_mutex);
			continue;
		}

		serial = data->fifo_serial;
		g_mutex_unlock (&data->fifo_mutex);

		/* May block, and may call our status and flush methods. */
		len = xmms_output_read (data->output, buf, sizeof (buf));

		g_mutex_lock (&data->fifo_mutex);

		if (len <= 0 || serial != data->fifo_serial)
			continue;

		/* There is always room for a chunk beyond the target. */
		pos = (data->fifo_pos + data->fifo_fill) % XMMS_PIPEWIRE_FIFO_SIZE;
		cnt = MIN (len, XMMS_PIPEWIRE_FIFO_SIZE - pos);
		memcpy (data->fifo + pos, buf, cnt);
		memcpy (data->fifo, buf + cnt, len - cnt);
		data->fifo_fill += len;
	}

	g_mutex_unlock (&data->fifo_mutex);

	return NULL;
}

static void
xmms_pipewire_on_process (void *userdata)
{
	xmms_pipewire_data_t *data = userdata;
	struct pw_buffer *pwb;
	struct spa_data *d;
	guint8 *dst;
	gint want, got = 0, cnt;
	guint64 n_frames;
	gboolean drained;

	if (!data->stream)
		return;

	pwb = pw_stream_dequeue_buffer (data->stream);
	if (!pwb) {
		XMMS_DBG ("PipeWire out of buffers");
		return;
	}

	d = &pwb->buffer->datas[0];
	dst = d->data;
	if (!dst) {
		pw_stream_queue_buffer (data->stream, pwb);
		return;
	}

	n_frames = MIN (d->maxsize, XMMS_PIPEWIRE_MAX_REQUEST) / XMMS_PIPEWIRE_STRIDE;
	if (pwb->requested)
		n_frames = MIN (n_frames, pwb->requested);
	want = n_frames * XMMS_PIPEWIRE_STRIDE;

	g_mutex_lock (&data->fifo_mutex);

	data->fifo_target = MAX (2 * want, XMMS_PIPEWIRE_MIN_FILL);

	/* On underrun play silence until there is enough data again, rather
	 * than chopping up what we have. */
	if (data->fifo_fill >= want || data->draining) {
		got = MIN (want, data->fifo_fill);
		cnt = MIN (got, XMMS_PIPEWIRE_FIFO_SIZE - data->fifo_pos);
		memcpy (dst, data->fifo + data->fifo_pos, cnt);
		memcpy (dst + cnt, data->fifo, got - cnt);
		data->fifo_pos = (data->fifo_pos + got) % XMMS_PIPEWIRE_FIFO_SIZE;
		data->fifo_fill -= got;
	}

	drained = data->draining && data->fifo_fill == 0;
	g_cond_signal (&data->fifo_cond);

	g_mutex_unlock (&data->fifo_mutex);

	memset (dst + got, 0, want - got);

	d->chunk->offset = 0;
	d->chunk->stride = XMMS_PIPEWIRE_STRIDE;
	d->chunk->size = want;
	pwb->size = n_frames;

	pw_stream_queue_buffer (data->stream, pwb);

	/* That was the last buffer, get notified when it has been played. */
	if (drained)
		pw_stream_flush (data->stream, true);
}

static void
xmms_pipewire_on_drained (void *userdata)
{
	xmms_pipewire_data_t *data = userdata;
	gboolean draining;

	g_mutex_lock (&data->fifo_mutex);
	draining = data->draining;
	data->draining = FALSE;
	g_mutex_unlock (&data->fifo_mutex);

	/* Playback may have been started again in the meantime. */
	if (data->stream && draining)
		pw_stream_set_active (data->stream, false);
}

static void
xmms_pipewire_on_param_changed (void *userdata, uint32_t id,
                                const struct spa_pod *param)
{
	xmms_pipewire_data_t *data = userdata;
	struct spa_audio_info_raw info;

	if (!data->stream || !param || id != SPA_PARAM_Format)
		return;

	spa_zero (info);
	if (spa_format_audio_raw_parse (param, &info) < 0 || info.rate == 0)
		return;

	XMMS_DBG ("PipeWire negotiated format: %u Hz, %u ch",
	          info.rate, info.channels);

	/* Wake up new() which is waiting for the rate. */
	if (data->samplerate == 0) {
		data->samplerate = info.rate;
		pw_thread_loop_signal (data->loop, false);
	}
}

/*
 * Pick up volume changes, including those made by other programs.
 */
static void
xmms_pipewire_on_control_info (void *userdata, uint32_t id,
                               const struct pw_stream_control *control)
{
	xmms_pipewire_data_t *data = userdata;
	float linear = 0.0f;
	gint volume;
	guint i;

	/* Before that we only get to see the defaults. */
	if (!data->stream || !data->volume_applied)
		return;

	if (id != SPA_PROP_channelVolumes || control->n_values == 0)
		return;

	for (i = 0; i < control->n_values; i++)
		linear = MAX (linear, control->values[i]);

	volume = cbrtf (linear) * 100.0f + 0.5f;
	g_atomic_int_set (&data->volume, CLAMP (volume, 0, 100));
}

static gboolean
xmms_pipewire_stop_playback (gpointer output)
{
	xmms_output_set_error (output, NULL);

	return G_SOURCE_REMOVE;
}

/*
 * Must be called with the thread loop locked or stopped.
 */
static void
xmms_pipewire_cancel_stop (xmms_pipewire_data_t *data)
{
	if (data->stop_source) {
		g_source_destroy (data->stop_source);
		g_source_unref (data->stop_source);
		data->stop_source = NULL;
	}
}

static void
xmms_pipewire_on_state_changed (void *userdata, enum pw_stream_state old,
                                enum pw_stream_state state, const char *error)
{
	xmms_pipewire_data_t *data = userdata;
	gboolean running;

	if (!data->stream)
		return;

	if (state == PW_STREAM_STATE_PAUSED && !data->volume_applied)
		xmms_pipewire_apply_volume (data);

	/* The stream gets unconnected when the server goes away. */
	if (state != PW_STREAM_STATE_ERROR &&
	    state != PW_STREAM_STATE_UNCONNECTED)
		return;

	xmms_log_error ("PipeWire stream error: %s",
	                error ? error : "disconnected");

	/* Errors are also reported for problems that leave the stream itself
	 * intact, in which case its actual state is a different one. */
	data->error = TRUE;
	if (pw_stream_get_state (data->stream, NULL) == state)
		data->lost = TRUE;

	/* Unblock new() if it is still waiting for negotiation. */
	pw_thread_loop_signal (data->loop, false);

	g_mutex_lock (&data->fifo_mutex);
	running = data->running;
	g_mutex_unlock (&data->fifo_mutex);

	/* Changing the playback status takes locks that may be held by someone
	 * waiting for the thread loop, so leave that to the main loop. */
	if (running) {
		xmms_pipewire_cancel_stop (data);
		data->stop_source = g_idle_source_new ();
		g_source_set_callback (data->stop_source, xmms_pipewire_stop_playback,
		                       data->output, NULL);
		g_source_attach (data->stop_source, NULL);
	}
}

static gboolean
xmms_pipewire_volume_set (xmms_output_t *output, const gchar *channel_name,
                          guint volume)
{
	xmms_pipewire_data_t *data;
	xmms_config_property_t *cv;
	gchar buf[4];

	g_return_val_if_fail (output, FALSE);
	g_return_val_if_fail (channel_name, FALSE);
	g_return_val_if_fail (volume <= 100, FALSE);

	data = xmms_output_private_data_get (output);
	g_return_val_if_fail (data, FALSE);

	pw_thread_loop_lock (data->loop);
	g_atomic_int_set (&data->volume, volume);
	/* Otherwise it is applied as soon as the stream is ready. */
	if (data->stream && data->volume_applied)
		xmms_pipewire_apply_volume (data);
	pw_thread_loop_unlock (data->loop);

	cv = xmms_output_config_lookup (output, "volume");
	g_snprintf (buf, sizeof (buf), "%u", volume);
	xmms_config_property_set_data (cv, buf);

	return TRUE;
}

static gboolean
xmms_pipewire_volume_get (xmms_output_t *output, const gchar **names,
                          guint *values, guint *num_channels)
{
	xmms_pipewire_data_t *data;

	g_return_val_if_fail (output, FALSE);

	data = xmms_output_private_data_get (output);
	g_return_val_if_fail (data, FALSE);
	g_return_val_if_fail (num_channels, FALSE);

	if (!*num_channels) {
		*num_channels = 1;
		return TRUE;
	}

	g_return_val_if_fail (*num_channels == 1, FALSE);
	g_return_val_if_fail (names, FALSE);
	g_return_val_if_fail (values, FALSE);

	names[0] = "master";
	values[0] = g_atomic_int_get (&data->volume);

	return TRUE;
}
