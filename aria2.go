package aria2g

import (
	"context"
	"fmt"
	"strconv"
)

// AddURI adds a download from one or more source URIs and returns its GID. position is optional; nil appends the
// download to aria2's queue.
func (c *Client) AddURI(ctx context.Context, uris []string, options Options, position *int) (string, error) {
	var gid string

	if uris == nil {
		uris = []string{}
	}

	p := []any{uris}

	if options != nil || position != nil {
		if options == nil {
			options = Options{}
		}

		p = append(p, options)
	}

	if position != nil {
		p = append(p, *position)
	}

	return gid, c.call(ctx, "addUri", &gid, p...)
}

// AddTorrent adds a base64-encoded torrent file and returns its GID. uris optionally provides web-seed URIs; position
// is nil to append to the queue.
func (c *Client) AddTorrent(ctx context.Context, torrent string, uris []string, options Options, position *int) (string, error) {
	var gid string

	p := []any{torrent}

	if uris != nil || options != nil || position != nil {
		if uris == nil {
			uris = []string{}
		}

		p = append(p, uris)
	}

	if options != nil || position != nil {
		if options == nil {
			options = Options{}
		}

		p = append(p, options)
	}

	if position != nil {
		p = append(p, *position)
	}

	return gid, c.call(ctx, "addTorrent", &gid, p...)
}

// AddMetalink adds a base64-encoded Metalink document and returns its download GIDs. position is nil to append the
// resulting downloads to the queue.
func (c *Client) AddMetalink(ctx context.Context, metalink string, options Options, position *int) ([]string, error) {
	var gids []string

	p := []any{metalink}

	if options != nil || position != nil {
		if options == nil {
			options = Options{}
		}

		p = append(p, options)
	}

	if position != nil {
		p = append(p, *position)
	}

	return gids, c.call(ctx, "addMetalink", &gids, p...)
}

// Remove removes a download gracefully and returns its GID.
func (c *Client) Remove(ctx context.Context, gid string) (string, error) {
	var r string
	return r, c.call(ctx, "remove", &r, gid)
}

// ForceRemove immediately removes a download and returns its GID.
func (c *Client) ForceRemove(ctx context.Context, gid string) (string, error) {
	var r string
	return r, c.call(ctx, "forceRemove", &r, gid)
}

// Pause pauses a download and returns its GID.
func (c *Client) Pause(ctx context.Context, gid string) (string, error) {
	var r string
	return r, c.call(ctx, "pause", &r, gid)
}

// PauseAll pauses every active download.
func (c *Client) PauseAll(ctx context.Context) error {
	var r string
	return c.call(ctx, "pauseAll", &r)
}

// ForcePause immediately pauses a download and returns its GID.
func (c *Client) ForcePause(ctx context.Context, gid string) (string, error) {
	var r string
	return r, c.call(ctx, "forcePause", &r, gid)
}

// ForcePauseAll immediately pauses every active download.
func (c *Client) ForcePauseAll(ctx context.Context) error {
	var r string
	return c.call(ctx, "forcePauseAll", &r)
}

// Unpause resumes a paused download and returns its GID.
func (c *Client) Unpause(ctx context.Context, gid string) (string, error) {
	var r string
	return r, c.call(ctx, "unpause", &r, gid)
}

// UnpauseAll resumes every paused download.
func (c *Client) UnpauseAll(ctx context.Context) error {
	var r string
	return c.call(ctx, "unpauseAll", &r)
}

// TellStatus returns status for gid. Pass nil or an empty keys slice for all fields.
func (c *Client) TellStatus(ctx context.Context, gid string, keys []string) (Download, error) {
	var r Download

	p := []any{gid}

	if len(keys) > 0 {
		p = append(p, keys)
	}

	return r, c.call(ctx, "tellStatus", &r, p...)
}

// TellActive returns every active download. keys limits returned status fields.
func (c *Client) TellActive(ctx context.Context, keys []string) ([]Download, error) {
	var r []Download

	if len(keys) == 0 {
		return r, c.call(ctx, "tellActive", &r)
	}

	return r, c.call(ctx, "tellActive", &r, keys)
}

// TellWaiting returns up to num queued downloads beginning at offset. keys limits fields.
func (c *Client) TellWaiting(ctx context.Context, offset, num int, keys []string) ([]Download, error) {
	var r []Download

	p := []any{offset, num}

	if len(keys) > 0 {
		p = append(p, keys)
	}

	return r, c.call(ctx, "tellWaiting", &r, p...)
}

// TellStopped returns up to num stopped downloads beginning at offset. keys limits fields.
func (c *Client) TellStopped(ctx context.Context, offset, num int, keys []string) ([]Download, error) {
	var r []Download

	p := []any{offset, num}

	if len(keys) > 0 {
		p = append(p, keys)
	}

	return r, c.call(ctx, "tellStopped", &r, p...)
}

// ChangePosition moves a queued download and returns its new zero-based position. how must be one of aria2's position
// modes: POS_SET, POS_CUR, or POS_END.
func (c *Client) ChangePosition(ctx context.Context, gid string, pos int, how PositionMode) (int, error) {
	var r int
	return r, c.call(ctx, "changePosition", &r, gid, pos, how)
}

// ChangeURI removes and adds source URIs for a file. It returns removed and added counts. position is nil to use
// aria2's default insertion position.
func (c *Client) ChangeURI(ctx context.Context, gid string, fileIndex int, del, add []string, position *int) ([2]int, error) {
	var r [2]int

	if del == nil {
		del = []string{}
	}

	if add == nil {
		add = []string{}
	}

	p := []any{gid, fileIndex, del, add}

	if position != nil {
		p = append(p, *position)
	}

	return r, c.call(ctx, "changeUri", &r, p...)
}

// GetOption returns the options currently applied to a download.
func (c *Client) GetOption(ctx context.Context, gid string) (Options, error) {
	var r Options
	return r, c.call(ctx, "getOption", &r, gid)
}

// ChangeOption changes options for a download while it is active or waiting.
func (c *Client) ChangeOption(ctx context.Context, gid string, options Options) error {
	var r string
	return c.call(ctx, "changeOption", &r, gid, options)
}

// GetGlobalOption returns aria2's global options.
func (c *Client) GetGlobalOption(ctx context.Context) (Options, error) {
	var r Options
	return r, c.call(ctx, "getGlobalOption", &r)
}

// ChangeGlobalOption updates aria2's changeable global options.
func (c *Client) ChangeGlobalOption(ctx context.Context, options Options) error {
	var r string
	return c.call(ctx, "changeGlobalOption", &r, options)
}

// GetGlobalStat returns aggregate transfer speeds and download counts.
func (c *Client) GetGlobalStat(ctx context.Context) (GlobalStat, error) {
	var r GlobalStat
	return r, c.call(ctx, "getGlobalStat", &r)
}

// PurgeDownloadResult removes all completed and errored download results.
func (c *Client) PurgeDownloadResult(ctx context.Context) error {
	var r string
	return c.call(ctx, "purgeDownloadResult", &r)
}

// RemoveDownloadResult removes one completed, errored, or removed download result and returns "OK" on success.
func (c *Client) RemoveDownloadResult(ctx context.Context, gid string) (string, error) {
	var r string
	return r, c.call(ctx, "removeDownloadResult", &r, gid)
}

// GetVersion returns the aria2 version and enabled features.
func (c *Client) GetVersion(ctx context.Context) (Version, error) {
	var r Version
	return r, c.call(ctx, "getVersion", &r)
}

// GetSessionInfo returns the current aria2 session identifier.
func (c *Client) GetSessionInfo(ctx context.Context) (SessionInfo, error) {
	var r SessionInfo
	return r, c.call(ctx, "getSessionInfo", &r)
}

// Shutdown requests a graceful aria2 shutdown after active downloads stop.
func (c *Client) Shutdown(ctx context.Context) error {
	var r string
	return c.call(ctx, "shutdown", &r)
}

// ForceShutdown immediately stops aria2, interrupting active downloads.
func (c *Client) ForceShutdown(ctx context.Context) error {
	var r string
	return c.call(ctx, "forceShutdown", &r)
}

// SaveSession writes the current session to aria2's configured session file.
func (c *Client) SaveSession(ctx context.Context) error {
	var r string
	return c.call(ctx, "saveSession", &r)
}

// ListMethods returns the RPC methods advertised by aria2.
func (c *Client) ListMethods(ctx context.Context) ([]string, error) {
	var r []string
	return r, c.Call(ctx, "system.listMethods", &r)
}

// ListNotifications returns the notifications emitted by aria2.
func (c *Client) ListNotifications(ctx context.Context) ([]string, error) {
	var r []string
	return r, c.Call(ctx, "system.listNotifications", &r)
}

// GetFiles returns file metadata and source URIs for a download.
func (c *Client) GetFiles(ctx context.Context, gid string) ([]File, error) {
	var r []File
	return r, c.call(ctx, "getFiles", &r, gid)
}

// GetURIs returns the source URIs for the one-based fileIndex in a download using getFiles. aria2.getUris has no
// file-index parameter. An invalid or missing file index returns an error.
func (c *Client) GetURIs(ctx context.Context, gid string, fileIndex int) ([]URI, error) {
	if fileIndex < 1 {
		return nil, fmt.Errorf("aria2g: file index must be positive, got %d", fileIndex)
	}
	files, err := c.GetFiles(ctx, gid)
	if err != nil {
		return nil, err
	}
	want := strconv.Itoa(fileIndex)
	for _, file := range files {
		if file.Index == want {
			return file.URIs, nil
		}
	}

	return nil, fmt.Errorf("aria2g: file index %d not found in download %q", fileIndex, gid)
}

// GetPeers returns connected BitTorrent peers for a download.
func (c *Client) GetPeers(ctx context.Context, gid string) ([]Peer, error) {
	var r []Peer
	return r, c.call(ctx, "getPeers", &r, gid)
}

// GetServers returns per-file HTTP/FTP server information for a download.
func (c *Client) GetServers(ctx context.Context, gid string) ([]Server, error) {
	var r []Server
	return r, c.call(ctx, "getServers", &r, gid)
}

// GetPieceStat returns piece-completion information using tellStatus. aria2 has no getPieceStat RPC method; this is a
// convenience operation retained for callers that only need the three piece-related fields.
func (c *Client) GetPieceStat(ctx context.Context, gid string) (Bitfield, error) {
	status, err := c.TellStatus(ctx, gid, []string{"bitfield", "completedLength", "totalLength"})
	if err != nil {
		return Bitfield{}, err
	}

	return Bitfield{
		Bitfield:        status.Bitfield,
		CompletedLength: status.CompletedLength,
		TotalLength:     status.TotalLength,
	}, nil
}
