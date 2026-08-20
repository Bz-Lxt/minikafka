package beijing

import "time"

var Beijing = time.FixedZone("CST", 8*3600)

func Now() time.Time {
	return time.Now().In(Beijing)
}

func NowMilli() int64 {
	return time.Now().UnixMilli()
}

func Format(ms int64) string {
	return time.UnixMilli(ms).In(Beijing).Format("2006-01-02 15:04:05")
}
