package btrfs

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Output of `btrfs filesystem usage -b` as root on an 11-device pool with RAID1C3 metadata, trimmed.
const rootUsage = `Overall:
    Device size:		    21864345329664
    Device allocated:		    21806351712256
    Device unallocated:		       57993617408
    Device missing:		                 0
    Device slack:		                 0
    Used:			    17529101946880
    Free (estimated):		     4302459588608	(min: 4263797177002)
    Free (statfs, df):		     4302448029696
    Data ratio:			              1.00
    Metadata ratio:		              3.00
    Global reserve:		         536870912	(used: 0)
    Multiple profiles:		                no

Data,single: Size:21690173685760, Used:17445707714560 (80.43%)
   /dev/sdf1	241467129856
   /dev/sdd1	7955389874176

Metadata,RAID1C3: Size:38692454400, Used:27795308544 (71.84%)
   /dev/sdf1	7516192768
   /dev/sdd1	3221225472

System,RAID1C3: Size:33554432, Used:2768896 (8.25%)
   /dev/sdi1	  33554432

Unallocated:
   /dev/sdf1	1074790400
   /dev/sdm1	1074790400
   /dev/sdl1	3222274048
   /dev/sdd1	42950721536
   /dev/sda1	   1048576
`

func TestParseUsageRoot(t *testing.T) {
	var u Usage
	parseUsage(&u, []byte(rootUsage))
	if !u.HasBtrfsDetail || u.TotalBytes != 21864345329664 || u.UnallocatedBytes != 57993617408 ||
		u.UsedBytes != 17529101946880 || u.FreeBytes != 4302459588608 || u.SlackBytes != 0 {
		t.Fatalf("overall: %+v", u)
	}
	if u.MetadataProfile != "RAID1C3" {
		t.Fatalf("metadata profile %q", u.MetadataProfile)
	}
	if len(u.DeviceUnallocated) != 5 || u.DeviceUnallocated["/dev/sdd1"] != 42950721536 || u.DeviceUnallocated["/dev/sda1"] != 1048576 {
		t.Fatalf("devices: %v", u.DeviceUnallocated)
	}
	if n := u.DevicesWithUnallocated(MetadataChunkBytes); n != 4 {
		t.Fatalf("devices with 1 GiB: %d", n)
	}
}

func TestParseUsageNonRoot(t *testing.T) {
	// Without root btrfs-progs prints the section headers but no per-device lines.
	var nonRoot strings.Builder
	for _, l := range strings.Split(rootUsage, "\n") {
		if !strings.HasPrefix(l, "   /dev/") {
			nonRoot.WriteString(l + "\n")
		}
	}
	var u Usage
	parseUsage(&u, []byte(nonRoot.String()))
	if !u.HasBtrfsDetail || u.UnallocatedBytes != 57993617408 || u.MetadataProfile != "RAID1C3" || u.DeviceUnallocated != nil {
		t.Fatalf("%+v", u)
	}
}

func TestUnallocatedShortfall(t *testing.T) {
	const GiB = 1 << 30
	devs := func(v ...uint64) map[string]uint64 {
		m := map[string]uint64{}
		for i, x := range v {
			m[string(rune('a'+i))] = x
		}
		return m
	}
	base := Usage{HasBtrfsDetail: true, TotalBytes: 20000 * GiB, MetadataProfile: "RAID1C3"}
	for _, c := range []struct {
		name     string
		unalloc  uint64
		devices  map[string]uint64
		profile  string
		minPct   float64
		minBytes uint64
		want     string
	}{
		{"pct below", 5 * GiB, nil, "RAID1C3", 5, 0, "< min 5.00%"},
		{"pct ok", 1100 * GiB, nil, "RAID1C3", 5, 0, ""},
		{"pct ignores devices", 1100 * GiB, devs(1100 * GiB), "RAID1C3", 5, 0, ""},
		{"bytes below", 54 * GiB, devs(40*GiB, 3*GiB, 3*GiB), "RAID1C3", 5, 100 * GiB, "< min 100 GiB"},
		{"bytes replaces pct", 150 * GiB, devs(50*GiB, 50*GiB, 50*GiB), "RAID1C3", 5, 100 * GiB, ""},
		{"two devices only", 200 * GiB, devs(199*GiB, GiB, 1<<20), "RAID1C3", 5, 100 * GiB, "only 2 device(s)"},
		{"dup needs one", 200 * GiB, devs(200 * GiB), "DUP", 5, 100 * GiB, ""},
		{"raid1 needs two", 200 * GiB, devs(200 * GiB), "RAID1", 5, 100 * GiB, "RAID1 metadata needs 2"},
		{"no device data", 200 * GiB, nil, "RAID1C3", 5, 100 * GiB, ""},
	} {
		u := base
		u.UnallocatedBytes, u.DeviceUnallocated, u.MetadataProfile = c.unalloc, c.devices, c.profile
		got := u.UnallocatedShortfall(c.minPct, c.minBytes)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
	if got := (Usage{}).UnallocatedShortfall(5, 100*GiB); got != "" {
		t.Errorf("no btrfs detail: %q", got)
	}
}

func TestRunDetail(t *testing.T) {
	start := time.Now()
	if _, err := runDetail(100*time.Millisecond, "sleep", "5"); !errors.Is(err, errDetailTimeout) {
		t.Fatalf("err = %v, want timeout", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %s", d)
	}
	out, err := runDetail(5*time.Second, "echo", "hi")
	if err != nil || string(out) != "hi\n" {
		t.Fatalf("%q %v", out, err)
	}
	if out, err := runDetail(0, "echo", "hi"); err != nil || string(out) != "hi\n" {
		t.Fatalf("no limit: %q %v", out, err)
	}
	if _, err := runDetail(time.Second, "false"); err == nil || errors.Is(err, errDetailTimeout) {
		t.Fatalf("failing command: %v", err)
	}
}
