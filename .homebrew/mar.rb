class Mar < Formula
  desc "Universal Data Container and high-performance archival utility"
  homepage "https://github.com/earthframe/mar"
  url "https://github.com/earthframe/mar/archive/refs/tags/v0.3.2.tar.gz"
  sha256 "8931f0cb6d6b1d2ef4db2578d298d3effc43b29087b26c3db4254bb2ecb987ac"
  license "Apache-2.0"
  head "https://github.com/earthframe/mar.git", branch: "main"

  depends_on "rust" => :build

  def install
    system "cargo", "install", *std_cargo_args(path: "rust"), "--bin", "mar"
    man1.install "man/mar.1"
    bash_completion.install "completions/bash/mar"
    zsh_completion.install "completions/zsh/_mar"
  end

  test do
    assert_match "mar version #{version}", shell_output("#{bin}/mar version")

    (testpath/"test.txt").write("Hello, MAR!")
    system bin/"mar", "create", "test.mar", "test.txt"
    assert_predicate testpath/"test.mar", :exist?
    assert_match "test.txt", shell_output("#{bin}/mar list test.mar")
  end
end
