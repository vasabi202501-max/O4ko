package com.klub21gentlemen.app;

import android.annotation.SuppressLint;
import android.app.Activity;
import android.animation.ValueAnimator;
import android.graphics.Canvas;
import android.graphics.Color;
import android.graphics.Paint;
import android.graphics.RadialGradient;
import android.graphics.Shader;
import android.graphics.Typeface;
import android.os.Bundle;
import android.os.Handler;
import android.os.Looper;
import android.view.Gravity;
import android.view.View;
import android.view.Window;
import android.view.animation.DecelerateInterpolator;
import android.webkit.CookieManager;
import android.webkit.JavascriptInterface;
import android.webkit.WebChromeClient;
import android.webkit.WebResourceRequest;
import android.webkit.WebSettings;
import android.webkit.WebView;
import android.webkit.WebViewClient;
import android.widget.FrameLayout;
import android.widget.Toast;
import android.os.VibrationEffect;
import android.os.Vibrator;
import android.content.Context;

public class MainActivity extends Activity {
    private static final String GAME_URL = "https://o4ko.onrender.com/";
    private FrameLayout root;
    private WebView webView;
    private View splash;
    private boolean pageReady = false;

    @SuppressLint({"SetJavaScriptEnabled", "AddJavascriptInterface"})
    @Override
    protected void onCreate(Bundle savedInstanceState) {
        super.onCreate(savedInstanceState);
        Window window = getWindow();
        window.setStatusBarColor(Color.rgb(9, 13, 17));
        window.setNavigationBarColor(Color.rgb(9, 13, 17));
        window.getDecorView().setSystemUiVisibility(0);

        root = new FrameLayout(this);
        root.setBackgroundColor(Color.rgb(9, 13, 17));
        setContentView(root);

        webView = new WebView(this);
        webView.setBackgroundColor(Color.rgb(9, 13, 17));
        WebSettings settings = webView.getSettings();
        settings.setJavaScriptEnabled(true);
        settings.setDomStorageEnabled(true);
        settings.setDatabaseEnabled(true);
        settings.setLoadsImagesAutomatically(true);
        settings.setMediaPlaybackRequiresUserGesture(false);
        settings.setSupportZoom(false);
        settings.setBuiltInZoomControls(false);
        settings.setDisplayZoomControls(false);
        settings.setCacheMode(WebSettings.LOAD_DEFAULT);
        settings.setUserAgentString(settings.getUserAgentString() + " Klub21Android/1.0");
        webView.addJavascriptInterface(new NativeBridge(this), "Klub21Native");

        CookieManager.getInstance().setAcceptCookie(true);
        CookieManager.getInstance().setAcceptThirdPartyCookies(webView, true);
        webView.setWebChromeClient(new WebChromeClient());
        webView.setWebViewClient(new WebViewClient() {
            @Override
            public boolean shouldOverrideUrlLoading(WebView view, WebResourceRequest request) {
                String host = request.getUrl().getHost();
                if (host != null && (host.equals("o4ko.onrender.com") || host.equals("telegram.org")
                        || host.endsWith(".wikimedia.org") || host.endsWith(".googleapis.com")
                        || host.endsWith(".gstatic.com"))) return false;
                return true;
            }

            @Override
            public void onPageFinished(WebView view, String url) {
                pageReady = true;
                if (splash != null) {
                    splash.animate().alpha(0f).setDuration(520).withEndAction(() -> {
                        root.removeView(splash);
                        splash = null;
                    }).start();
                }
            }

            @Override
            public void onReceivedError(WebView view, WebResourceRequest request,
                                        android.webkit.WebResourceError error) {
                if (request.isForMainFrame()) {
                    Toast.makeText(MainActivity.this,
                            "Не удалось подключиться. Проверь интернет и попробуй ещё раз.",
                            Toast.LENGTH_LONG).show();
                }
            }
        });

        root.addView(webView, new FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.MATCH_PARENT, FrameLayout.LayoutParams.MATCH_PARENT));

        if (savedInstanceState != null) webView.restoreState(savedInstanceState);
        else webView.loadUrl(GAME_URL);

        splash = new ClubSplash(this);
        splash.setAlpha(1f);
        root.addView(splash, new FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.MATCH_PARENT, FrameLayout.LayoutParams.MATCH_PARENT));
    }

    private static final class NativeBridge {
        private final Context context;
        NativeBridge(Context context) { this.context = context.getApplicationContext(); }

        @JavascriptInterface
        public void haptic(String kind) {
            Vibrator vibrator = (Vibrator) context.getSystemService(VIBRATOR_SERVICE);
            if (vibrator == null || !vibrator.hasVibrator()) return;
            long[] pattern = "stuk".equals(kind) ? new long[]{0, 35, 45, 70}
                    : "win".equals(kind) ? new long[]{0, 24, 35, 24, 35, 55}
                    : new long[]{0, 18};
            if (android.os.Build.VERSION.SDK_INT >= 26)
                vibrator.vibrate(VibrationEffect.createWaveform(pattern, -1));
            else vibrator.vibrate(pattern, -1);
        }
    }

    private static final class ClubSplash extends View {
        private final Paint p = new Paint(Paint.ANTI_ALIAS_FLAG);
        private final ValueAnimator animator;
        private float angle = 0f;
        private float pulse = 1f;
        private final float density;

        ClubSplash(Context context) {
            super(context);
            density = getResources().getDisplayMetrics().density;
            setLayerType(View.LAYER_TYPE_SOFTWARE, null);
            animator = ValueAnimator.ofFloat(0f, 360f);
            animator.setDuration(14000);
            animator.setRepeatCount(ValueAnimator.INFINITE);
            animator.setInterpolator(new android.view.animation.LinearInterpolator());
            animator.addUpdateListener(a -> {
                angle = (float) a.getAnimatedValue();
                pulse = 1f + 0.035f * (float)Math.sin(Math.toRadians(angle * 2.2));
                invalidate();
            });
            animator.start();
        }

        private float dp(float v) { return v * density; }

        @Override protected void onDraw(Canvas c) {
            super.onDraw(c);
            float w = getWidth(), h = getHeight(), cx = w / 2f, cy = h * 0.40f;
            p.setShader(new RadialGradient(cx, cy, Math.max(w, h) * .72f,
                    new int[]{Color.rgb(31, 35, 34), Color.rgb(13, 18, 21), Color.rgb(7, 10, 13)},
                    null, Shader.TileMode.CLAMP));
            c.drawRect(0, 0, w, h, p);
            p.setShader(null);

            p.setStyle(Paint.Style.STROKE);
            p.setStrokeWidth(dp(1.2f));
            p.setColor(0x55D8B66D);
            c.drawCircle(cx, cy, dp(112) * pulse, p);
            p.setStrokeWidth(dp(1));
            p.setColor(0x22D8B66D);
            c.drawCircle(cx, cy, dp(128), p);
            c.save();
            c.rotate(angle, cx, cy);
            for (int i = 0; i < 8; i++) {
                c.save();
                c.rotate(i * 45f, cx, cy);
                p.setStyle(Paint.Style.FILL);
                p.setColor(i % 2 == 0 ? 0xFFE0C17A : 0xFF8C7447);
                android.graphics.Path needle = new android.graphics.Path();
                needle.moveTo(cx, cy - dp(91));
                needle.lineTo(cx + dp(8), cy - dp(8));
                needle.lineTo(cx, cy - dp(18));
                needle.lineTo(cx - dp(8), cy - dp(8));
                needle.close();
                c.drawPath(needle, p);
                c.restore();
            }
            c.restore();

            p.setStyle(Paint.Style.STROKE);
            p.setStrokeWidth(dp(1.5f));
            p.setColor(0xFFD8B66D);
            c.drawCircle(cx, cy, dp(24), p);
            p.setStyle(Paint.Style.FILL);
            p.setColor(0xFFE5C77F);
            c.drawCircle(cx, cy, dp(5), p);

            p.setTextAlign(Paint.Align.CENTER);
            p.setTypeface(Typeface.create("serif", Typeface.BOLD));
            p.setColor(0xFFE6D2A4);
            p.setTextSize(dp(27));
            c.drawText("КЛУБ 21", cx, cy + dp(174), p);
            p.setTextSize(dp(15));
            p.setLetterSpacingCompat(0);
            p.setColor(0xFFB99A60);
            c.drawText("ДЖЕНТЛЬМЕН", cx, cy + dp(201), p);
            p.setTextSize(dp(10));
            p.setTypeface(Typeface.create("sans-serif", Typeface.NORMAL));
            p.setColor(0x887F8A8D);
            c.drawText("ПРИСОЕДИНЯЕМСЯ К ИГРЕ", cx, cy + dp(246), p);
        }
    }

    @Override public void onBackPressed() {
        if (webView != null && webView.canGoBack()) webView.goBack();
        else super.onBackPressed();
    }

    @Override protected void onSaveInstanceState(Bundle outState) {
        if (webView != null) webView.saveState(outState);
        super.onSaveInstanceState(outState);
    }

    @Override protected void onDestroy() {
        if (webView != null) {
            webView.stopLoading();
            webView.destroy();
            webView = null;
        }
        super.onDestroy();
    }
}
