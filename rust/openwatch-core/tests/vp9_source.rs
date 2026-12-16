use openwatch::{is_vp9_keyframe, Vp9Backend, Vp9Source, Vp9SourceOptions};

#[tokio::test]
async fn rejects_invalid_settings() {
    assert!(Vp9Source::open("", Vp9SourceOptions::default())
        .await
        .is_err());
}

#[tokio::test]
async fn capture_file() {
    let Ok(path) = std::env::var("OPENWATCH_TEST_VIDEO") else {
        return;
    };
    for backend in [Vp9Backend::Auto, Vp9Backend::Gstreamer, Vp9Backend::Ffmpeg] {
        let mut source = Vp9Source::open(
            &path,
            Vp9SourceOptions {
                backend,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            source.backend(),
            if backend == Vp9Backend::Auto {
                Vp9Backend::Gstreamer
            } else {
                backend
            }
        );
        let mut frames = 0;
        while let Some(frame) = source.next_frame().await.unwrap() {
            if frames == 0 {
                assert!(is_vp9_keyframe(&frame).unwrap());
            }
            frames += 1;
        }
        assert_eq!(frames, 10);
    }
}
