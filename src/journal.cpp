#include "dualtrade/journal.hpp"
#include <cerrno>
#include <filesystem>
#include <map>
#include <sstream>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

namespace dt {
namespace {
bool closed_event(std::string_view event, Fixed filled) {
    if (filled<0 || ((event=="filled" || event=="partial") && !filled) ||
        ((event=="reserved" || event=="intent" || event=="unused" || event=="accepted" ||
          event=="live" || event=="rejected") && filled))
        throw std::invalid_argument("inconsistent journal fill");
    if (event=="filled" || event=="canceled" || event=="expired" ||
        event=="rejected" || event=="unused") return true;
    if (event=="reserved" || event=="intent" || event=="unknown" ||
        event=="live" || event=="accepted" || event=="partial") return false;
    throw std::invalid_argument("unknown journal event");
}

struct File {
    int fd;
    explicit File(int handle) : fd(handle) {
        if (fd < 0) throw std::runtime_error("cannot open order journal");
    }
    File(const File&) = delete;
    File& operator=(const File&) = delete;
    ~File() { ::close(fd); }
    void sync() {
        if (::fsync(fd)) throw std::runtime_error("cannot persist order journal");
    }
    off_t lock(int how) {
        struct stat info{};
        if (::flock(fd,how|LOCK_NB) || ::fstat(fd,&info) || !S_ISREG(info.st_mode) || info.st_uid!=::geteuid() ||
            info.st_nlink!=1 || (info.st_mode&0077))
            throw std::runtime_error("unsafe or unavailable journal, expected owner-only regular file");
        return info.st_size;
    }
};
} // namespace

void Journal::append(std::span<const JournalRecord> records) const {
    if (records.empty()) return;
    std::string data;
    const auto prefix = std::to_string(now_ms()) + " " + std::string(market_.traits().name) + " " + market_.base + " ";
    for (const auto& row : records) {
        check_id(row.id);
        closed_event(row.event, row.filled);
        data += prefix + row.id + " " + row.event + " " + format(row.filled) + "\n";
    }

    File file(::open(path_.c_str(), O_APPEND | O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600));
    const auto initial_size=file.lock(LOCK_EX);
    // Do not splice another intent onto a record torn by an earlier crash.
    if (initial_size) {
        char tail{};
        if (::pread(file.fd,&tail,1,initial_size-1)!=1 || tail!='\n')
            throw std::runtime_error("incomplete journal tail, refusing append");
    }
    for (size_t pos = 0; pos < data.size();) {
        const auto written = ::write(file.fd, data.data()+pos, data.size()-pos);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) throw std::runtime_error("cannot append order journal");
        pos += static_cast<size_t>(written);
    }
    file.sync();
    if (!initial_size) {
        auto parent = std::filesystem::path(path_).parent_path();
        File directory(::open(parent.empty() ? "." : parent.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
        directory.sync();
    }
}

std::vector<JournalRecord> Journal::unresolved() const {
    File file(::open(path_.c_str(),O_RDONLY|O_CLOEXEC|O_NOFOLLOW|O_NONBLOCK));
    file.lock(LOCK_SH);
    std::map<std::string,JournalRecord> active;
    auto consume=[&](const std::string& line) {
        std::istringstream input(line);
        std::int64_t time{};
        std::string venue,base,id,event,quantity,extra;
        if (!(input>>time>>venue>>base>>id>>event>>quantity) || time<=0 || input>>extra)
            throw std::runtime_error("malformed journal line");
        if (venue!=market_.traits().name || base!=market_.base) return;
        check_id(id);
        const auto filled=decimal(quantity);
        if (auto it=active.find(id); it!=active.end() && filled<it->second.filled)
            throw std::runtime_error("journal fill regression");
        if (closed_event(event,filled)) active.erase(id);
        else active[id]={id,event,filled};
    };
    std::string line;
    char bytes[8192];
    for (;;) {
        const auto n=::read(file.fd,bytes,sizeof(bytes));
        if (n<0 && errno==EINTR) continue;
        if (n<0) throw std::runtime_error("journal read failed");
        if (!n) break;
        for (ssize_t i=0;i<n;++i) {
            if (bytes[i]=='\n') {
                consume(line);
                line.clear();
            } else {
                if (line.size()>=1024) throw std::runtime_error("oversized journal line");
                line+=bytes[i];
            }
        }
    }
    if (!line.empty()) throw std::runtime_error("incomplete journal tail");
    std::vector<JournalRecord> result;
    result.reserve(active.size());
    for (auto& pair:active) result.push_back(std::move(pair.second));
    return result;
}

std::vector<std::string> Journal::reserve(size_t count) const {
    if (!count || count > execution::pool) throw std::invalid_argument("invalid reservation count");
    std::vector<std::string> ids;
    std::vector<JournalRecord> rows;
    ids.reserve(count);
    rows.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        ids.push_back(new_id());
        rows.push_back({ids.back(), "reserved"});
    }
    append(rows);
    return ids;
}

void Journal::record(const std::string& id, std::string_view event, Fixed filled) const {
    JournalRecord row{id, std::string(event), filled};
    append({&row, 1});
}
} // namespace dt
