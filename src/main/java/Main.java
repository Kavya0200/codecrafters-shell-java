import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

public class Main {
    private static Path cwd = Paths.get("").toAbsolutePath().normalize();
    private static final List<Job> jobs = new ArrayList<>();

    private record Job(int num, Process process, String command) {}

    public static void main(String[] args) throws Exception {
        BufferedReader reader = new BufferedReader(new InputStreamReader(System.in));
        while (true) {
            reapDone();
            System.out.print("$ ");
            System.out.flush();
            String line = reader.readLine();
            if (line == null) break;
            String original = line.trim();
            List<String> tokens = parse(line);
            if (tokens.isEmpty()) continue;

            // Extract redirections
            String stdoutFile = null, stderrFile = null;
            boolean appOut = false, appErr = false;
            List<String> cmd = new ArrayList<>();
            for (int i = 0; i < tokens.size(); i++) {
                String t = tokens.get(i);
                if ((t.equals(">") || t.equals("1>")) && i + 1 < tokens.size())      { stdoutFile = tokens.get(++i); appOut = false; }
                else if ((t.equals(">>") || t.equals("1>>")) && i + 1 < tokens.size()){ stdoutFile = tokens.get(++i); appOut = true;  }
                else if (t.equals("2>") && i + 1 < tokens.size())                     { stderrFile = tokens.get(++i); appErr = false; }
                else if (t.equals("2>>") && i + 1 < tokens.size())                    { stderrFile = tokens.get(++i); appErr = true;  }
                else cmd.add(t);
            }

            // Background
            boolean bg = false;
            if (!cmd.isEmpty() && cmd.get(cmd.size() - 1).equals("&")) {
                bg = true;
                cmd.remove(cmd.size() - 1);
            }
            if (cmd.isEmpty()) continue;

            // Pipeline
            if (cmd.contains("|")) {
                runPipeline(cmd, stdoutFile, appOut, stderrFile, appErr);
                continue;
            }

            String c = cmd.get(0);
            if (isBuiltin(c) && stderrFile != null) {
                if (appErr) ensureFile(stderrFile); else truncate(stderrFile);
            }

            switch (c) {
                case "exit" -> { return; }
                case "echo" -> writeOut(cmd.size() > 1 ? String.join(" ", cmd.subList(1, cmd.size())) : "", stdoutFile, appOut);
                case "pwd"  -> writeOut(cwd.toString(), stdoutFile, appOut);
                case "cd"   -> { if (cmd.size() >= 2) cd(cmd.get(1), stderrFile, appErr); }
                case "type" -> { if (cmd.size() >= 2) writeOut(typeOf(cmd.get(1)), stdoutFile, appOut); }
                case "jobs" -> handleJobs(stdoutFile, appOut);
                default     -> runExternal(cmd, stdoutFile, appOut, stderrFile, appErr, bg, original);
            }
        }
    }

    // ── Pipeline ──────────────────────────────────────────────────────────────

    private static void runPipeline(List<String> tokens, String sof, boolean ao, String sef, boolean ae) throws Exception {
        List<List<String>> stages = splitPipe(tokens);
        if (stages == null || stages.size() < 2) return;

        int lastBI = -1;
        for (int i = 0; i < stages.size(); i++)
            if (!stages.get(i).isEmpty() && isBuiltin(stages.get(i).get(0))) lastBI = i;

        if (lastBI == -1) { runExtPipeline(stages, sof, ao, sef, ae); return; }

        String biOut = builtinOutput(stages.get(lastBI), sef, ae);
        if (lastBI == stages.size() - 1) { writeExact(biOut, sof, ao); return; }

        runExtPipelineWithInput(stages.subList(lastBI + 1, stages.size()),
                biOut.getBytes(StandardCharsets.UTF_8), sof, ao, sef, ae);
    }

    private static List<List<String>> splitPipe(List<String> tokens) {
        List<List<String>> stages = new ArrayList<>();
        List<String> cur = new ArrayList<>();
        for (String t : tokens) {
            if (t.equals("|")) { if (cur.isEmpty()) return null; stages.add(cur); cur = new ArrayList<>(); }
            else cur.add(t);
        }
        if (cur.isEmpty()) return null;
        stages.add(cur);
        return stages;
    }

    private static void runExtPipeline(List<List<String>> stages, String sof, boolean ao, String sef, boolean ae) throws Exception {
        List<ProcessBuilder> builders = new ArrayList<>();
        for (List<String> s : stages) {
            if (s.isEmpty()) return;
            if (findExec(s.get(0)) == null) { writeErr(s.get(0) + ": command not found", sef, ae); return; }
            ProcessBuilder pb = new ProcessBuilder(s);
            pb.directory(cwd.toFile());
            pb.redirectError(ProcessBuilder.Redirect.INHERIT);
            builders.add(pb);
        }
        builders.get(0).redirectInput(ProcessBuilder.Redirect.INHERIT);
        configFinalOutput(builders.get(builders.size() - 1), sof, ao, sef, ae);
        List<Process> procs = ProcessBuilder.startPipeline(builders);
        procs.get(procs.size() - 1).waitFor();
        for (int i = 0; i < procs.size() - 1; i++) stopProc(procs.get(i));
    }

    private static void runExtPipelineWithInput(List<List<String>> stages, byte[] input,
            String sof, boolean ao, String sef, boolean ae) throws Exception {
        if (stages.isEmpty()) { writeExact(new String(input, StandardCharsets.UTF_8), sof, ao); return; }
        List<ProcessBuilder> builders = new ArrayList<>();
        for (List<String> s : stages) {
            if (s.isEmpty()) return;
            if (findExec(s.get(0)) == null) { writeErr(s.get(0) + ": command not found", sef, ae); return; }
            ProcessBuilder pb = new ProcessBuilder(s);
            pb.directory(cwd.toFile());
            pb.redirectError(ProcessBuilder.Redirect.INHERIT);
            builders.add(pb);
        }
        configFinalOutput(builders.get(builders.size() - 1), sof, ao, sef, ae);
        if (builders.size() == 1) {
            Process p = builders.get(0).start();
            feedProcess(p, input);
            p.waitFor();
            return;
        }
        List<Process> procs = ProcessBuilder.startPipeline(builders);
        feedProcess(procs.get(0), input);
        procs.get(procs.size() - 1).waitFor();
        for (int i = 0; i < procs.size() - 1; i++) stopProc(procs.get(i));
    }

    private static void configFinalOutput(ProcessBuilder pb, String sof, boolean ao, String sef, boolean ae) {
        if (sof == null) pb.redirectOutput(ProcessBuilder.Redirect.INHERIT);
        else { File f = resolve(sof).toFile(); pb.redirectOutput(ao ? ProcessBuilder.Redirect.appendTo(f) : ProcessBuilder.Redirect.to(f)); }
        if (sef == null) pb.redirectError(ProcessBuilder.Redirect.INHERIT);
        else { File f = resolve(sef).toFile(); pb.redirectError(ae ? ProcessBuilder.Redirect.appendTo(f) : ProcessBuilder.Redirect.to(f)); }
    }

    private static void feedProcess(Process p, byte[] data) {
        try (OutputStream os = p.getOutputStream()) { os.write(data); os.flush(); } catch (IOException ignored) {}
    }

    private static String builtinOutput(List<String> cmd, String sef, boolean ae) throws IOException {
        if (cmd.isEmpty()) return "";
        String nl = System.lineSeparator();
        return switch (cmd.get(0)) {
            case "echo" -> (cmd.size() > 1 ? String.join(" ", cmd.subList(1, cmd.size())) : "") + nl;
            case "pwd"  -> cwd + nl;
            case "type" -> cmd.size() < 2 ? "" : typeOf(cmd.get(1)) + nl;
            case "jobs" -> { String o = buildJobsOutput(); yield o.isEmpty() ? "" : o + nl; }
            case "cd"   -> { if (cmd.size() >= 2) cd(cmd.get(1), sef, ae); yield ""; }
            default     -> "";
        };
    }

    // ── External command ──────────────────────────────────────────────────────

    private static void runExternal(List<String> cmd, String sof, boolean ao, String sef, boolean ae,
            boolean bg, String original) throws Exception {
        if (findExec(cmd.get(0)) == null) { writeErr(cmd.get(0) + ": command not found", sef, ae); return; }
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.directory(cwd.toFile());
        pb.redirectInput(ProcessBuilder.Redirect.INHERIT);
        if (sof == null) pb.redirectOutput(ProcessBuilder.Redirect.INHERIT);
        else { File f = resolve(sof).toFile(); pb.redirectOutput(ao ? ProcessBuilder.Redirect.appendTo(f) : ProcessBuilder.Redirect.to(f)); }
        if (sef == null) pb.redirectError(ProcessBuilder.Redirect.INHERIT);
        else { File f = resolve(sef).toFile(); pb.redirectError(ae ? ProcessBuilder.Redirect.appendTo(f) : ProcessBuilder.Redirect.to(f)); }
        Process p = pb.start();
        if (bg) {
            int n = nextJobNum();
            jobs.add(new Job(n, p, original));
            System.out.println("[" + n + "] " + p.pid());
        } else {
            p.waitFor();
        }
    }

    // ── Background jobs ───────────────────────────────────────────────────────

    private static void handleJobs(String sof, boolean ao) throws IOException {
        String out = buildJobsOutput();
        if (out.isEmpty()) {
            if (sof != null) { if (ao) ensureFile(sof); else truncate(sof); }
            return;
        }
        writeOut(out, sof, ao);
    }

    private static String buildJobsOutput() {
        if (jobs.isEmpty()) return "";
        Job cur = jobs.get(jobs.size() - 1);
        Job prev = jobs.size() >= 2 ? jobs.get(jobs.size() - 2) : null;
        List<Job> sorted = new ArrayList<>(jobs);
        sorted.sort(Comparator.comparingInt(Job::num));
        StringBuilder sb = new StringBuilder();
        List<Job> done = new ArrayList<>();
        for (int i = 0; i < sorted.size(); i++) {
            Job j = sorted.get(i);
            String marker = j == cur ? "+" : j == prev ? "-" : " ";
            boolean finished = isDone(j.process());
            String status, disp;
            if (finished) { status = "Done"; disp = stripAmp(j.command()); reap(j.process()); done.add(j); }
            else { status = "Running"; disp = j.command(); }
            sb.append(String.format("[%d]%s  %-24s%s", j.num(), marker, status, disp));
            if (i < sorted.size() - 1) sb.append(System.lineSeparator());
        }
        jobs.removeAll(done);
        return sb.toString();
    }

    private static void reapDone() {
        if (jobs.isEmpty()) return;
        Job cur = jobs.get(jobs.size() - 1);
        Job prev = jobs.size() >= 2 ? jobs.get(jobs.size() - 2) : null;
        List<Job> sorted = new ArrayList<>(jobs);
        sorted.sort(Comparator.comparingInt(Job::num));
        List<Job> done = new ArrayList<>();
        for (Job j : sorted) {
            if (isDone(j.process())) {
                String marker = j == cur ? "+" : j == prev ? "-" : " ";
                reap(j.process());
                System.out.printf("[%d]%s  %-24s%s%n", j.num(), marker, "Done", stripAmp(j.command()));
                done.add(j);
            }
        }
        jobs.removeAll(done);
    }

    private static boolean isDone(Process p) {
        if (!p.isAlive()) return true;
        try { return p.waitFor(100, TimeUnit.MILLISECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return false; }
    }

    private static void reap(Process p) {
        try { p.waitFor(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private static void stopProc(Process p) {
        if (!p.isAlive()) { reap(p); return; }
        p.destroy();
        try { if (!p.waitFor(100, TimeUnit.MILLISECONDS)) { p.destroyForcibly(); p.waitFor(); } }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    private static int nextJobNum() {
        int n = 1;
        while (true) {
            final int nn = n;
            if (jobs.stream().noneMatch(j -> j.num() == nn)) return n;
            n++;
        }
    }

    private static String stripAmp(String s) { return s.replaceFirst("\\s*&\\s*$", ""); }

    // ── Builtins ──────────────────────────────────────────────────────────────

    private static boolean isBuiltin(String c) {
        return Set.of("echo", "exit", "type", "pwd", "cd", "jobs").contains(c);
    }

    private static String typeOf(String c) {
        if (isBuiltin(c)) return c + " is a shell builtin";
        String p = findExec(c);
        return p != null ? c + " is " + p : c + ": not found";
    }

    private static void cd(String dir, String sef, boolean ae) throws IOException {
        Path next;
        if (dir.equals("~")) {
            String home = System.getenv("HOME");
            if (home == null || home.isEmpty()) { writeErr("cd: ~: No such file or directory", sef, ae); return; }
            next = Paths.get(home);
        } else {
            Path p = Paths.get(dir);
            next = p.isAbsolute() ? p : cwd.resolve(p);
        }
        next = next.toAbsolutePath().normalize();
        if (Files.isDirectory(next)) cwd = next;
        else writeErr("cd: " + dir + ": No such file or directory", sef, ae);
    }

    private static String findExec(String cmd) {
        String path = System.getenv("PATH");
        if (path == null || path.isEmpty()) return null;
        for (String dir : path.split(File.pathSeparator)) {
            File f = new File(dir, cmd);
            if (f.isFile() && f.canExecute()) return f.getPath();
        }
        return null;
    }

    // ── Parsing ───────────────────────────────────────────────────────────────

    private static List<String> parse(String input) {
        List<String> args = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        boolean inSingle = false, inDouble = false, started = false;
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            if (inSingle) {
                if (ch == '\'') inSingle = false; else cur.append(ch);
                started = true;
            } else if (inDouble) {
                if (ch == '"') { inDouble = false; started = true; }
                else if (ch == '\\' && i + 1 < input.length()) {
                    char nx = input.charAt(i + 1);
                    if (nx == '"' || nx == '\\') { cur.append(nx); i++; } else cur.append('\\');
                    started = true;
                } else { cur.append(ch); started = true; }
            } else {
                if (ch == '\'') { inSingle = true; started = true; }
                else if (ch == '"') { inDouble = true; started = true; }
                else if (ch == '\\' && i + 1 < input.length()) { cur.append(input.charAt(++i)); started = true; }
                else if (Character.isWhitespace(ch)) {
                    if (started) { args.add(cur.toString()); cur.setLength(0); started = false; }
                } else { cur.append(ch); started = true; }
            }
        }
        if (started) args.add(cur.toString());
        return args;
    }

    // ── I/O helpers ───────────────────────────────────────────────────────────

    private static Path resolve(String name) {
        Path p = Paths.get(name);
        return p.isAbsolute() ? p.normalize() : cwd.resolve(p).normalize();
    }

    private static void truncate(String f) throws IOException {
        Files.writeString(resolve(f), "", StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
    }

    private static void ensureFile(String f) throws IOException {
        Path p = resolve(f); if (!Files.exists(p)) Files.createFile(p);
    }

    private static void writeOut(String text, String file, boolean append) throws IOException {
        writeExact(text + System.lineSeparator(), file, append);
    }

    private static void writeExact(String text, String file, boolean append) throws IOException {
        if (file == null) { System.out.print(text); System.out.flush(); return; }
        StandardOpenOption mode = append ? StandardOpenOption.APPEND : StandardOpenOption.TRUNCATE_EXISTING;
        Files.writeString(resolve(file), text, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, mode, StandardOpenOption.WRITE);
    }

    private static void writeErr(String text, String file, boolean append) throws IOException {
        if (file == null) { System.err.println(text); return; }
        StandardOpenOption mode = append ? StandardOpenOption.APPEND : StandardOpenOption.TRUNCATE_EXISTING;
        Files.writeString(resolve(file), text + System.lineSeparator(), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, mode, StandardOpenOption.WRITE);
    }
}