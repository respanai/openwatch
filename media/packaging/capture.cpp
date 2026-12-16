#include <openwatch/vp9_source.hpp>

int main(int argc, char** argv) {
    if (argc != 2) return 1;
    openwatch::Vp9Source source(argv[1], {openwatch::Vp9Backend::GStreamer});
    int count = 0;
    while (source.next_frame()) ++count;
    return count == 5 ? 0 : 1;
}
