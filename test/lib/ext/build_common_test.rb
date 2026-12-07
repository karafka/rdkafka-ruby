# frozen_string_literal: true

require "open3"
require "tmpdir"
require "fileutils"

describe "ext/build_common.sh" do
  describe "extract_if_needed" do
    let(:build_common) { File.expand_path("../../../ext/build_common.sh", __dir__) }
    let(:tarball) { Dir[File.expand_path("../../../dist/zlib-*.tar.gz", __dir__)].first }
    let(:source_dir) { File.basename(tarball, ".tar.gz") }

    def extract(dir, expected_dir)
      script = 'set -euo pipefail; source "$1"; extract_if_needed "$2" "$3"'
      Open3.capture2e("bash", "-c", script, "bash", build_common, File.basename(tarball), expected_dir, chdir: dir)
    end

    def tarball_entries(dir)
      out, status = Open3.capture2e("tar", "tzf", File.basename(tarball), chdir: dir)

      assert_predicate(status, :success?, out)
      out.lines.map { |line| line.chomp.delete_suffix("/") }.sort
    end

    def tree(dir, root)
      Dir.glob("#{root}/**/*", File::FNM_DOTMATCH, base: dir)
        .reject { |path| path.end_with?("/.") }
        .push(root)
        .sort
    end

    it "replaces an existing source directory with the tarball contents" do
      Dir.mktmpdir do |dir|
        FileUtils.cp(tarball, dir)
        FileUtils.mkdir_p(File.join(dir, source_dir))
        File.write(File.join(dir, source_dir, "configure"), "stale")
        File.write(File.join(dir, source_dir, "extra_file"), "stale")

        out, status = extract(dir, source_dir)

        assert_predicate(status, :success?, out)
        assert_equal(tarball_entries(dir), tree(dir, source_dir))
        refute_equal("stale", File.read(File.join(dir, source_dir, "configure")))
      end
    end

    it "replaces a symlink with a real directory and leaves its target untouched" do
      Dir.mktmpdir do |dir|
        FileUtils.cp(tarball, dir)
        target = File.join(dir, "target")
        FileUtils.mkdir_p(target)
        File.write(File.join(target, "kept"), "kept")
        File.symlink(target, File.join(dir, source_dir))

        out, status = extract(dir, source_dir)

        assert_predicate(status, :success?, out)
        refute(File.symlink?(File.join(dir, source_dir)))
        assert_equal(tarball_entries(dir), tree(dir, source_dir))
        assert_equal(["kept"], Dir.children(target))
      end
    end

    ["", ".", "..", "/x", "a/../b"].each do |unsafe_dir|
      it "refuses #{unsafe_dir.inspect} and removes nothing" do
        Dir.mktmpdir do |dir|
          FileUtils.cp(tarball, dir)
          FileUtils.mkdir_p(File.join(dir, "a"))
          before = tree(dir, ".")

          out, status = extract(dir, unsafe_dir)

          refute_predicate(status, :success?, out)
          assert_includes(out, "Refusing to replace directory")
          assert_equal(before, tree(dir, "."))
        end
      end
    end
  end
end
