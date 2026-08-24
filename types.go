package aria2g

// Options are aria2 option key/value pairs. Values are normally strings. The header and index-out options may also be
// []string, as defined by aria2's RPC protocol.
type Options map[string]any

// PositionMode controls how ChangePosition interprets its pos argument.
type PositionMode string

const (
	// PositionSet moves a download to the absolute zero-based position pos.
	PositionSet PositionMode = "POS_SET"
	// PositionCurrent moves a download by pos positions relative to its current position.
	PositionCurrent PositionMode = "POS_CUR"
	// PositionEnd moves a download by pos positions relative to the end of the queue.
	PositionEnd PositionMode = "POS_END"
)

const (
	// NotificationDownloadStart is emitted when a download starts.
	NotificationDownloadStart = "aria2.onDownloadStart"
	// NotificationDownloadPause is emitted when a download is paused.
	NotificationDownloadPause = "aria2.onDownloadPause"
	// NotificationDownloadStop is emitted when a download is stopped by the user.
	NotificationDownloadStop = "aria2.onDownloadStop"
	// NotificationDownloadComplete is emitted when a download completes.
	NotificationDownloadComplete = "aria2.onDownloadComplete"
	// NotificationDownloadError is emitted when a download stops because of an error.
	NotificationDownloadError = "aria2.onDownloadError"
	// NotificationBTDownloadComplete is emitted when a BitTorrent download completes and seeding begins.
	NotificationBTDownloadComplete = "aria2.onBtDownloadComplete"
)

// URI describes a source URI and its health state.
type URI struct {
	URI    string `json:"uri"`
	Status string `json:"status"`
}

// File describes one file in a download and its source URIs.
type File struct {
	Index           string `json:"index"`
	Path            string `json:"path"`
	Length          string `json:"length"`
	CompletedLength string `json:"completedLength"`
	Selected        string `json:"selected"`
	URIs            []URI  `json:"uris"`
}

// Bitfield contains piece-completion information for a download.
type Bitfield struct {
	Bitfield        string `json:"bitfield"`
	CompletedLength string `json:"completedLength"`
	TotalLength     string `json:"totalLength"`
}

// Peer describes a connected BitTorrent peer.
type Peer struct {
	PeerID        string `json:"peerId"`
	IP            string `json:"ip"`
	Port          string `json:"port"`
	Bitfield      string `json:"bitfield"`
	AmChoking     string `json:"amChoking"`
	PeerChoking   string `json:"peerChoking"`
	DownloadSpeed string `json:"downloadSpeed"`
	UploadSpeed   string `json:"uploadSpeed"`
	Seeder        string `json:"seeder"`
}

// Server groups the HTTP or FTP servers used for one file in a download.
type Server struct {
	Index   string       `json:"index"`
	Servers []ServerInfo `json:"servers"`
}

// ServerInfo describes one HTTP or FTP source and its current transfer speed.
type ServerInfo struct {
	URI           string `json:"uri"`
	CurrentURI    string `json:"currentUri"`
	DownloadSpeed string `json:"downloadSpeed"`
}

// Bittorrent contains BitTorrent-specific download metadata.
type Bittorrent struct {
	AnnounceList [][]string     `json:"announceList"`
	Comment      string         `json:"comment"`
	CreationDate int64          `json:"creationDate"`
	Mode         string         `json:"mode"`
	Info         BittorrentInfo `json:"info"`
}

// BittorrentInfo contains metadata from a torrent's info dictionary.
type BittorrentInfo struct {
	Name string `json:"name"`
}

// Download is a download status as returned by tellActive/tellWaiting/tellStopped.
type Download struct {
	GID                    string      `json:"gid"`
	Status                 string      `json:"status"`
	TotalLength            string      `json:"totalLength"`
	CompletedLength        string      `json:"completedLength"`
	UploadLength           string      `json:"uploadLength"`
	Bitfield               string      `json:"bitfield"`
	DownloadSpeed          string      `json:"downloadSpeed"`
	UploadSpeed            string      `json:"uploadSpeed"`
	InfoHash               string      `json:"infoHash"`
	NumSeeders             string      `json:"numSeeders"`
	Seeder                 string      `json:"seeder"`
	PieceLength            string      `json:"pieceLength"`
	NumPieces              string      `json:"numPieces"`
	Connections            string      `json:"connections"`
	ErrorCode              string      `json:"errorCode"`
	ErrorMessage           string      `json:"errorMessage"`
	FollowedBy             []string    `json:"followedBy"`
	Following              string      `json:"following"`
	BelongsTo              string      `json:"belongsTo"`
	Dir                    string      `json:"dir"`
	Files                  []File      `json:"files"`
	Bittorrent             *Bittorrent `json:"bittorrent,omitempty"`
	VerifiedLength         string      `json:"verifiedLength"`
	VerifyIntegrityPending string      `json:"verifyIntegrityPending"`
}

// GlobalStat contains aria2's aggregate transfer speeds and download counts.
type GlobalStat struct {
	DownloadSpeed   string `json:"downloadSpeed"`
	UploadSpeed     string `json:"uploadSpeed"`
	NumActive       string `json:"numActive"`
	NumWaiting      string `json:"numWaiting"`
	NumStopped      string `json:"numStopped"`
	NumStoppedTotal string `json:"numStoppedTotal"`
}

// Version describes the running aria2 version and its enabled features.
type Version struct {
	Version         string   `json:"version"`
	EnabledFeatures []string `json:"enabledFeatures"`
}

// SessionInfo identifies the running aria2 session.
type SessionInfo struct {
	SessionID string `json:"sessionId"`
}
