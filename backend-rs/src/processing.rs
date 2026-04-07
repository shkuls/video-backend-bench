use image::codecs::jpeg::JpegEncoder;
use image::{DynamicImage, ImageFormat};
use std::io::Cursor;

#[derive(Clone, Copy, Debug, Default)]
pub enum Effect {
    #[default]
    Edge,
    Grayscale,
    Blur,
    Invert,
}

impl Effect {
    pub fn from_str(s: &str) -> Self {
        match s {
            "grayscale" => Effect::Grayscale,
            "blur" => Effect::Blur,
            "invert" => Effect::Invert,
            _ => Effect::Edge,
        }
    }
}

pub fn process_frame(jpeg_bytes: &[u8], effect: Effect) -> Result<Vec<u8>, String> {
    let img = image::load_from_memory_with_format(jpeg_bytes, ImageFormat::Jpeg)
        .map_err(|e| format!("JPEG decode: {e}"))?;

    let result = match effect {
        Effect::Edge => {
            let gray = img.to_luma8();
            // imageproc applies sigma=1.4 gaussian blur internally, which reduces
            // max gradient from ~1140 to ~516. Thresholds 50/100 match OpenCV's 100/200.
            let edges = imageproc::edges::canny(&gray, 50.0, 100.0);
            DynamicImage::ImageLuma8(edges)
        }
        Effect::Grayscale => {
            let gray = img.to_luma8();
            DynamicImage::ImageLuma8(gray)
        }
        Effect::Blur => {
            // Blur on full color image to match Python's cv2.GaussianBlur
            let rgb = img.to_rgb8();
            let blurred = imageproc::filter::gaussian_blur_f32(&rgb, 3.0);
            DynamicImage::ImageRgb8(blurred)
        }
        Effect::Invert => {
            let mut rgb = img.to_rgb8();
            image::imageops::invert(&mut rgb);
            DynamicImage::ImageRgb8(rgb)
        }
    };

    let mut buf = Vec::new();
    let mut cursor = Cursor::new(&mut buf);
    let encoder = JpegEncoder::new_with_quality(&mut cursor, 80);
    result
        .write_with_encoder(encoder)
        .map_err(|e| format!("JPEG encode: {e}"))?;

    Ok(buf)
}
