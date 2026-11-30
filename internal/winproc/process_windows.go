package winproc

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unsafe"

	"golang.org/x/sys/windows"
)

type Process struct {
	PID          uint32
	process, job windows.Handle
	mu           sync.Mutex
	timer        *time.Timer
}

type Options struct {
	Path, Dir string
	Args, Env []string
	// RawCommandLine is used only for cmd.exe's distinct parsing rules.
	RawCommandLine string
	Files          [3]*os.File
	Console        windows.Handle
}

func Start(o Options) (*Process, error) {
	app, err := windows.UTF16PtrFromString(o.Path)
	if err != nil {
		return nil, err
	}
	cmdline := o.RawCommandLine
	if cmdline == "" {
		cmdline = windows.ComposeCommandLine(append([]string{o.Path}, o.Args...))
	}
	command, err := windows.UTF16PtrFromString(cmdline)
	if err != nil {
		return nil, err
	}
	var dir *uint16
	if o.Dir != "" {
		dir, err = windows.UTF16PtrFromString(o.Dir)
		if err != nil {
			return nil, err
		}
	}
	for _, entry := range o.Env {
		if strings.ContainsRune(entry, 0) {
			return nil, fmt.Errorf("environment contains NUL")
		}
	}
	environment := utf16.Encode([]rune(strings.Join(o.Env, "\x00") + "\x00\x00"))
	attrs, err := windows.NewProcThreadAttributeList(1)
	if err != nil {
		return nil, err
	}
	defer attrs.Delete()
	info := windows.StartupInfoEx{ProcThreadAttributeList: attrs.List()}
	info.Cb = uint32(unsafe.Sizeof(info))
	inherit := o.Console == 0
	flags := uint32(windows.EXTENDED_STARTUPINFO_PRESENT | windows.CREATE_SUSPENDED | windows.CREATE_UNICODE_ENVIRONMENT | windows.CREATE_NEW_PROCESS_GROUP)
	if !inherit {
		// Windows may duplicate the parent's redirected standard handles even
		// with bInheritHandles=false. Explicitly request zero handles so the
		// attached pseudoconsole supplies all three. See microsoft/terminal#15814.
		info.Flags |= windows.STARTF_USESTDHANDLES
		// For this attribute lpValue is the HPCON itself, not its address.
		if err := attrs.Update(windows.PROC_THREAD_ATTRIBUTE_PSEUDOCONSOLE, unsafe.Pointer(uintptr(o.Console)), unsafe.Sizeof(o.Console)); err != nil {
			return nil, err
		}
	} else {
		flags |= windows.CREATE_NO_WINDOW
		var handles [3]windows.Handle
		current := windows.CurrentProcess()
		for i, file := range o.Files {
			if file == nil {
				return nil, fmt.Errorf("missing standard handle %d", i)
			}
			if err := windows.DuplicateHandle(current, windows.Handle(file.Fd()), current, &handles[i], 0, true, windows.DUPLICATE_SAME_ACCESS); err != nil {
				return nil, err
			}
			defer windows.CloseHandle(handles[i])
		}
		info.Flags |= windows.STARTF_USESTDHANDLES
		info.StdInput, info.StdOutput, info.StdErr = handles[0], handles[1], handles[2]
		if err := attrs.Update(windows.PROC_THREAD_ATTRIBUTE_HANDLE_LIST, unsafe.Pointer(&handles[0]), unsafe.Sizeof(handles)); err != nil {
			return nil, err
		}
	}
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = windows.CloseHandle(job)
		}
	}()
	limits := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	limits.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(job, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&limits)), uint32(unsafe.Sizeof(limits))); err != nil {
		return nil, err
	}
	var created windows.ProcessInformation
	if err := windows.CreateProcess(app, command, nil, nil, inherit, flags, &environment[0], dir, &info.StartupInfo, &created); err != nil {
		return nil, err
	}
	defer windows.CloseHandle(created.Thread)
	defer func() {
		if !success {
			_ = windows.TerminateProcess(created.Process, 1)
			_ = windows.CloseHandle(created.Process)
		}
	}()
	// Assign before any user code runs, so descendants cannot escape the job.
	if err := windows.AssignProcessToJobObject(job, created.Process); err != nil {
		return nil, err
	}
	if _, err := windows.ResumeThread(created.Thread); err != nil {
		return nil, err
	}
	success = true
	return &Process{PID: created.ProcessId, process: created.Process, job: job}, nil
}

func (p *Process) Wait() (int, error) {
	if _, err := windows.WaitForSingleObject(p.process, windows.INFINITE); err != nil {
		return 1, err
	}
	var exit uint32
	if err := windows.GetExitCodeProcess(p.process, &exit); err != nil {
		return 1, err
	}
	return int(exit), nil
}

func (p *Process) Kill() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.job == 0 {
		return nil
	}
	return windows.TerminateJobObject(p.job, 1)
}

func (p *Process) Interrupt(grace time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.job == 0 || p.timer != nil {
		return
	}
	// CTRL_BREAK is available only to processes sharing our console. For a
	// hidden non-console child or an unavailable pseudoconsole, the job timer
	// remains the termination guarantee.
	_ = windows.GenerateConsoleCtrlEvent(windows.CTRL_BREAK_EVENT, p.PID)
	p.timer = time.AfterFunc(grace, func() { _ = p.Kill() })
}

func (p *Process) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.timer != nil {
		p.timer.Stop()
	}
	if p.job != 0 {
		_ = windows.CloseHandle(p.job)
		p.job = 0
	}
	if p.process != 0 {
		_ = windows.CloseHandle(p.process)
		p.process = 0
	}
}
